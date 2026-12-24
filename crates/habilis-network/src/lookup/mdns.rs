//! The mDNS leg of the lookup layer: same-LAN multicast publish/resolve
//! of the seed-derived `rendezvous_id`. Wired only when `--mdns` is in
//! the allowlist; it accelerates same-LAN bootstrap and is one of the
//! independently-sufficient reliability layers (see the lookup glossary
//! in AGENTS.md).

use anyhow::{Context, Result};
use std::collections::HashMap;
use std::sync::{Arc, Weak};

use futures_util::{Stream, StreamExt as _};
use iroh::address_lookup::{self, AddressLookup, EndpointData};
use iroh::{Endpoint, EndpointAddr, EndpointId};
use iroh_mdns_address_lookup::{DiscoveryEvent, MdnsAddressLookup};
use n0_future::boxed::BoxStream;
use tokio::sync::mpsc;

use super::LanEvent;

use iroh::endpoint_info;
use n0_future::task;
use std::future;

/// What a member of a mesh puts in the user data of its endpoint, so that another member can tell it from a beacon, a
/// probe or an underlay in the service of the mesh.
pub(crate) const MEMBER_MARK: &str = "hn1:member";

fn lookup_in(endpoint: &Endpoint, service: String) -> Result<MdnsAddressLookup> {
    let builder = MdnsAddressLookup::builder().service_name(service);
    let lookup = builder.build(endpoint.id());
    lookup.context("building mDNS address-lookup")
}

fn add(endpoint: &Endpoint, lookup: impl AddressLookup) -> Result<()> {
    let services = endpoint
        .address_lookup()
        .map_err(|err| anyhow::anyhow!("{err:?}"))
        .context("endpoint has no address-lookup services for mDNS")?;
    services.add(lookup);
    tracing::debug!("mDNS address-lookup wired (LAN multicast publish + resolve)");
    Ok(())
}

/// Open the mDNS service `service` on a bound endpoint, for as long as the endpoint lives. In iroh 1.0 the
/// provider is a companion crate built from the endpoint id and added to the
/// endpoint's address-lookup services.
pub(super) fn open(endpoint: &Endpoint, service: String) -> Result<()> {
    add(endpoint, lookup_in(endpoint, service)?)
}

/// The mDNS lookup of a mesh on the endpoint of a member. iroh keeps each lookup until the endpoint ends, and an
/// injected endpoint lives longer than a mesh, so this one does nothing after the mesh dropped the lookup.
#[derive(Debug)]
struct WhileInTheMesh(Weak<MdnsAddressLookup>);

impl AddressLookup for WhileInTheMesh {
    fn publish(&self, data: &EndpointData) {
        if let Some(lookup) = self.0.upgrade() {
            lookup.publish(data);
        }
    }

    fn resolve(
        &self,
        endpoint_id: EndpointId,
    ) -> Option<BoxStream<Result<address_lookup::Item, address_lookup::Error>>> {
        self.0.upgrade()?.resolve(endpoint_id)
    }
}

/// Whether a record has the mark of a member.
pub(crate) fn is_member(user_data: Option<&endpoint_info::UserData>) -> bool {
    user_data.is_some_and(|data| data.to_string() == MEMBER_MARK)
}

/// The members that the service announces, other than `own`: the records with the mark of a member.
pub(crate) async fn lan_events(
    lookup: &MdnsAddressLookup,
    own: EndpointId,
) -> impl Stream<Item = LanEvent> + Unpin + use<> {
    lookup.subscribe().await.filter_map(move |event| {
        future::ready(match event {
            DiscoveryEvent::Discovered { endpoint_info, .. }
                if endpoint_info.endpoint_id != own
                    && is_member(endpoint_info.data.user_data()) =>
            {
                Some(LanEvent::Seen(endpoint_info.into_endpoint_addr()))
            }
            DiscoveryEvent::Expired { endpoint_id } if endpoint_id != own => {
                Some(LanEvent::Gone(endpoint_id))
            }
            DiscoveryEvent::Discovered { .. } | DiscoveryEvent::Expired { .. } | _ => None,
        })
    })
}

/// Drop what the loop already knows. A `Seen` passes when the id is new or its addresses changed
/// (a repeat of the same record is the mDNS refresh, not news); a `Gone` passes only for an id that
/// was passed before, so an `Expired` for any other endpoint of the LAN ends here.
pub(crate) fn news_only(
    event: LanEvent,
    known: &mut HashMap<EndpointId, EndpointAddr>,
) -> Option<LanEvent> {
    match event {
        LanEvent::Seen(address) => {
            if known.get(&address.id) == Some(&address) {
                return None;
            }
            known.insert(address.id, address.clone());
            Some(LanEvent::Seen(address))
        }
        LanEvent::Gone(id) => known.remove(&id).map(|_| LanEvent::Gone(id)),
    }
}

/// Open the service `service` on the endpoint of a member, and give the other members that it announces, as a small
/// channel that the event loop reads. The service closes when the receiver is dropped.
///
/// The raw subscribe channel of the lookup holds 20 events and drops when it is full, with no
/// replay, and one peer makes dozens of events: so a task of its own owns the subscribe stream from
/// the moment of the call, filters by mark, drops what is no news, and forwards the rest. The loop
/// never reads the raw stream.
pub(super) async fn spawn_lan_contacts(
    endpoint: &Endpoint,
    service: String,
) -> Result<mpsc::Receiver<LanEvent>> {
    // the task holds the service open, and the endpoint has a weak handle on it
    let lookup = Arc::new(lookup_in(endpoint, service)?);
    let mut events = lan_events(&lookup, endpoint.id()).await;
    add(endpoint, WhileInTheMesh(Arc::downgrade(&lookup)))?;
    let (sender, receiver) = mpsc::channel(32);
    task::spawn(async move {
        let mut known = HashMap::new();
        loop {
            let event = tokio::select! {
                event = events.next() => event,
                () = sender.closed() => None,
            };
            let Some(event) = event else { break };
            if let Some(event) = news_only(event, &mut known)
                && sender.send(event).await.is_err()
            {
                break;
            }
        }
        drop(lookup);
    });
    Ok(receiver)
}
