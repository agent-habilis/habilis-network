//! Generated values of the wire vocabulary, for the property tests of this crate and of its users.
//! Each value goes through the constructor of its type, so a property sees only values that a
//! caller can have.

use arbitrary::{Result, Unstructured};
use habilis_network_property::{collection, unicode_char};

use crate::identifier::{MAX_CHARS, MIN_CHARS, is_forbidden, is_forbidden_mesh_name};
use crate::meshes::{LookupOpts, RelayChoice};
use crate::{MeshConfig, MeshName, MessageBody, Nickname, Seed};
use url::Url;

/// What stands in for a character that a type refuses.
const PLAIN: char = 'a';

/// A nickname of 1 to 32 characters of any UTF-8 width.
///
/// # Errors
/// The error of the input.
///
/// # Panics
/// If `Nickname` refuses a value that its own character rule allows.
pub fn nickname(input: &mut Unstructured<'_>) -> Result<Nickname> {
    let value = identifier(input, is_forbidden)?;
    Ok(Nickname::try_new(&value).expect("a value of the allowed characters is a nickname"))
}

/// A mesh name of 1 to 32 characters of any UTF-8 width.
///
/// # Errors
/// The error of the input.
///
/// # Panics
/// If `MeshName` refuses a value that its own character rule allows.
pub fn mesh_name(input: &mut Unstructured<'_>) -> Result<MeshName> {
    let value = identifier(input, is_forbidden_mesh_name)?;
    Ok(MeshName::try_new(&value).expect("a value of the allowed characters is a mesh name"))
}

fn identifier(input: &mut Unstructured<'_>, forbidden: fn(char) -> bool) -> Result<String> {
    let characters: Vec<char> = collection(input, MIN_CHARS..=MAX_CHARS, |input| {
        let character = unicode_char(input)?;
        Ok(if forbidden(character) {
            PLAIN
        } else {
            character
        })
    })?;
    Ok(characters.into_iter().collect())
}

/// Text of `max_chars` characters at most, of any UTF-8 width, whose only control characters are
/// tab, newline and carriage return.
///
/// # Errors
/// The error of the input.
pub fn plain_text(input: &mut Unstructured<'_>, max_chars: usize) -> Result<String> {
    let characters: Vec<char> = collection(input, 0..=max_chars, |input| {
        let character = unicode_char(input)?;
        let refused = character.is_control() && !matches!(character, '\n' | '\t' | '\r');
        Ok(if refused { PLAIN } else { character })
    })?;
    Ok(characters.into_iter().collect())
}

/// A message body of the text of [`plain_text`].
///
/// # Errors
/// The error of the input.
///
/// # Panics
/// If `MessageBody` refuses text with no control character but tab and newline.
pub fn message_body(input: &mut Unstructured<'_>, max_chars: usize) -> Result<MessageBody> {
    let value = plain_text(input, max_chars)?;
    Ok(MessageBody::try_new(&value).expect("text with no refused control character is a body"))
}

/// The seed of a mesh.
///
/// # Errors
/// The error of the input.
pub fn seed(input: &mut Unstructured<'_>) -> Result<Seed> {
    Ok(Seed::new(input.arbitrary()?))
}

/// The public preset, the loopback config or named relays, with or without a password verifier and
/// an issuer key. A relay can repeat in the list: the config takes a repeat.
///
/// # Errors
/// The error of the input.
///
/// # Panics
/// If `Url` refuses a written URL.
pub fn mesh_config(input: &mut Unstructured<'_>) -> Result<MeshConfig> {
    let mut config = match input.int_in_range(0..=2_u8)? {
        0 => MeshConfig::public_preset(),
        1 => MeshConfig::loopback(),
        _ => {
            let relays: Vec<Url> = collection(input, 1..=3, |input| {
                let host = input.int_in_range(0..=9_u8)?;
                let url = format!("https://relay{host}.example.com./");
                Ok(url.parse().expect("a relay URL"))
            })?;
            let lookups = LookupOpts {
                mdns: input.arbitrary()?,
                dht: input.arbitrary()?,
                relay_lookup: RelayChoice::Custom(relays),
            };
            let transport = MeshConfig::default_transport(&lookups);
            MeshConfig::new(lookups, None, None, transport)
        }
    };
    config.password = input.arbitrary()?;
    config.issuer_pubkey = input.arbitrary()?;
    Ok(config)
}

#[cfg(test)]
mod tests {
    use habilis_network_property::Property;

    use super::{PLAIN, mesh_config, plain_text};
    use crate::MeshConfig;
    use crate::meshes::RelayChoice;

    /// A property over a generator that makes 1 kind of value only still passes, so the kinds are
    /// counted here.
    #[test]
    fn prop_a_run_makes_text_beyond_the_stand_in_and_each_kind_of_config() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut text, mut public, mut loopback, mut named) = (false, false, false, false);
        Property::new(1024).check(|input| {
            text |= plain_text(input, 64)?
                .chars()
                .any(|character| character != PLAIN);
            let lookups = mesh_config(input)?.lookups;
            public |= lookups == MeshConfig::public_preset().lookups;
            loopback |= lookups == MeshConfig::loopback().lookups;
            named |= matches!(lookups.relay_lookup, RelayChoice::Custom(_));
            Ok(())
        });
        assert!(text, "no text with a character of its own");
        assert!(public, "no public preset");
        assert!(loopback, "no loopback config");
        assert!(named, "no config with named relays");
    }
}
