#[cfg(feature = "host")]
// One literal for each directive, joined by `concat!`: a string with continuation lines loses a
// directive when a line lacks its backslash, and rustfmt can rewrite such a string. A test parses
// every directive.
const SUBSYSTEMS: &str = concat!(
    "habilis_network::gossip=info,",
    "habilis_network::lookup=info,",
    "habilis_network::beacon=info,",
    "habilis_network::lifecycle=info,",
    "habilis_network::directory=info,",
    "habilis_network::messages=info,",
    "habilis_network::blob=info",
);

/// Default tracing directives when `RUST_LOG` is unset (`RUST_LOG`
/// wins). Quiets benign `noq_proto::connection`; release also drops the
/// env-dependent `n0_mainline::core` DHT-bootstrap ERROR; the `messages`
/// target is pinned on so it lands at any base level. See AGENTS.md.
///
/// Our own operational subsystems (gossip/lookup/beacon/lifecycle/directory)
/// are pinned to `info` in BOTH profiles so the always-on log file
/// carries the connectivity/lifecycle story even in a release build
/// (whose `error` base would otherwise drop every diagnostic) — the
/// same rationale as the `messages=info` pin. tracing writes only to
/// the file sink; `--output json` (stdout) is a separate path, so this
/// never affects the event stream.
#[cfg(feature = "host")]
#[must_use]
pub fn log_filter(consumer_pins: &str) -> tracing_subscriber::EnvFilter {
    use tracing_subscriber::EnvFilter;
    EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        EnvFilter::new(default_directives(!cfg!(debug_assertions), consumer_pins))
    })
}

/// The directives of one profile: its base level, the pinned subsystems, then the consumer pins.
/// A function of the profile, so that a debug build can test the directives of a release build.
#[cfg(feature = "host")]
fn default_directives(release: bool, consumer_pins: &str) -> String {
    let base = if release {
        "error,noq_proto::connection=off,n0_mainline::core=off"
    } else {
        "info,noq_proto::connection=off"
    };
    let mut directives = format!("{base},{SUBSYSTEMS}");
    if !consumer_pins.is_empty() {
        directives.push(',');
        directives.push_str(consumer_pins);
    }
    directives
}

#[cfg(all(test, feature = "host"))]
mod tests {
    use std::cell::RefCell;
    use std::env;

    use tracing::{Event, Subscriber, subscriber};
    use tracing_subscriber::layer::{Context, SubscriberExt};
    use tracing_subscriber::{EnvFilter, Layer};

    thread_local! {
        static SEEN: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }

    /// Records the target of each event that the filter lets through.
    struct Targets;

    impl<Sub: Subscriber> Layer<Sub> for Targets {
        fn on_event(&self, event: &Event<'_>, _context: Context<'_, Sub>) {
            let target = event.metadata().target().to_owned();
            SEEN.with_borrow_mut(|seen| seen.push(target));
        }
    }

    /// The targets of the events that `emit` logs and `directives` lets through, in order.
    fn targets_seen(directives: &str, emit: impl FnOnce()) -> Vec<String> {
        SEEN.with_borrow_mut(Vec::clear);
        let stack = tracing_subscriber::registry()
            .with(EnvFilter::new(directives))
            .with(Targets);
        subscriber::with_default(stack, emit);
        SEEN.take()
    }

    /// `n0_mainline` logs one ERROR when the routing table stays empty after a bootstrap. That
    /// depends on the network of the host, not on our code, and it is one `error!` in
    /// `n0_mainline::core`. The release default drops it. It keeps every other error: an error
    /// of another `n0_mainline` module and an error of ours.
    #[test]
    fn the_release_default_drops_the_dht_bootstrap_error_and_keeps_other_errors() {
        let directives = super::default_directives(true, "");

        let seen = targets_seen(&directives, || {
            tracing::error!(target: "n0_mainline::core", "Could not bootstrap the routing table");
            tracing::error!(target: "n0_mainline::actor::socket", "an error of another module");
            tracing::error!(target: "habilis_network::lookup", "an error of ours");
        });

        assert_eq!(
            seen,
            ["n0_mainline::actor::socket", "habilis_network::lookup"],
            "the release default must drop the bootstrap error of n0_mainline::core, and only it"
        );
    }

    /// The consumer pins come last, after a comma, and an empty list adds no comma: a trailing comma would be an empty directive.
    #[test]
    fn the_consumer_pins_follow_the_subsystems_after_one_comma() {
        let without = super::default_directives(false, "");
        let with = super::default_directives(false, "x=debug");

        assert!(
            !without.ends_with(','),
            "no pins, no trailing comma: {without}"
        );
        assert_eq!(
            with,
            format!("{without},x=debug"),
            "the pins follow after one comma"
        );
    }

    /// With no `RUST_LOG`, a debug build logs the info of a target that is not pinned, as the directives of a debug profile say,
    /// and not at the `error` of a release. The pins raise their own targets in both, so only a target of nobody's shows the base.
    #[test]
    fn a_debug_build_filters_at_info_unless_the_environment_says_otherwise() {
        if env::var_os("RUST_LOG").is_some() {
            return;
        }
        SEEN.with_borrow_mut(Vec::clear);
        let stack = tracing_subscriber::registry()
            .with(super::log_filter(""))
            .with(Targets);

        subscriber::with_default(stack, || {
            tracing::info!(target: "some::other::crate", "an info of a target that no pin names");
        });

        assert_eq!(
            SEEN.take(),
            ["some::other::crate"],
            "a debug build must not take the release base"
        );
    }

    /// A release build drops every line below `error` unless its target is pinned, so the blob
    /// eviction warning is pinned like the other subsystems.
    #[test]
    fn the_blob_target_is_pinned_at_every_base_level() {
        assert!(
            super::SUBSYSTEMS.contains("habilis_network::blob=info"),
            "habilis_network::blob is not pinned: {}",
            super::SUBSYSTEMS
        );
    }

    /// The list is one string with continuation lines. A line that lacks its backslash leaves a
    /// newline and spaces inside the string: `EnvFilter` drops that directive (the pin of the target
    /// that follows does not work in a release build), and the launcher prints a parse error on
    /// stderr. `contains` does not see it, so every directive is parsed here, each one alone and the
    /// whole list, and the list is exactly the pinned targets, each at `info`.
    #[test]
    fn every_directive_of_the_pinned_list_is_clean_and_parses() {
        use tracing_subscriber::EnvFilter;
        let pinned = [
            "habilis_network::gossip=info",
            "habilis_network::lookup=info",
            "habilis_network::beacon=info",
            "habilis_network::lifecycle=info",
            "habilis_network::directory=info",
            "habilis_network::messages=info",
            "habilis_network::blob=info",
        ];
        let directives: Vec<&str> = super::SUBSYSTEMS.split(',').collect();

        assert_eq!(
            directives, pinned,
            "the list holds exactly the pinned targets, with no whitespace inside a directive"
        );
        for directive in &directives {
            EnvFilter::try_new(directive)
                .unwrap_or_else(|error| panic!("{directive:?} does not parse: {error}"));
        }
        EnvFilter::try_new(super::SUBSYSTEMS)
            .unwrap_or_else(|error| panic!("the whole list does not parse: {error}"));
    }
}
