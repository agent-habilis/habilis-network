//! Resolving a join target: a mesh id.

mod join_target;
mod join_target_error;
mod resolve;
mod resolve_error;

pub use join_target::JoinTarget;
pub use join_target_error::JoinTargetError;
pub use resolve::resolve;
pub use resolve_error::ResolveError;

#[cfg(test)]
mod tests {
    use super::{JoinTarget, JoinTargetError, resolve};

    // The consumer builds its own "use the topic command instead" hint off this
    // variant, so the trimmed input has to survive classification verbatim.
    use crate::crypto;
    #[test]
    fn a_non_token_string_is_unrecognized_and_echoes_its_input() {
        let _guard = ::habilis_network_test_tracing::init();
        let parsed: Result<JoinTarget, _> = "  github.com/alice/proj ".parse();
        let error = parsed
            .expect_err("the input in this test is not a valid parsed id, so parsing refuses it");
        assert_eq!(
            error,
            JoinTargetError::Unrecognized("github.com/alice/proj".to_owned()),
            "a non-token string is unrecognized and echoes its input"
        );
        assert!(
            error.to_string().contains("github.com/alice/proj"),
            "got: {error}"
        );
    }

    fn known_mesh_id() -> String {
        use crate::meshes::{Mesh, MeshConfig, MeshName};
        Mesh::try_new(
            crypto::Seed::new([1u8; 32]),
            MeshName::try_new("test").expect("the literal \"test\" is a valid mesh name"),
            MeshConfig::loopback(),
        )
        .expect("the fixture seed, name and config form a valid mesh")
        .to_string()
    }

    #[test]
    fn resolve_passthrough_for_valid_mesh_id() {
        let _guard = ::habilis_network_test_tracing::init();
        let id = known_mesh_id();
        let target: JoinTarget = id.parse().expect("the id text in this test is a valid id");
        let mesh = resolve(&target).expect("the target in this test is a valid resolvable id");
        assert_eq!(mesh.to_string(), id, "a valid mesh id resolves to itself");
    }

    #[test]
    fn mistyped_mesh_id_reports_an_invalid_gossip_hash() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut mistyped = known_mesh_id();
        let replacement = if mistyped.ends_with('1') { "2" } else { "1" };
        mistyped.replace_range(mistyped.len() - 1.., replacement);
        let parsed: Result<JoinTarget, _> = mistyped.parse();
        let error = parsed
            .expect_err("the input in this test is not a valid parsed id, so parsing refuses it");
        assert_eq!(
            error.to_string(),
            "invalid gossip hash",
            "a mistyped mesh id reports an invalid gossip hash"
        );
    }

    #[test]
    fn join_target_classifies_valid_id() {
        let _guard = ::habilis_network_test_tracing::init();
        let id = known_mesh_id();
        let parsed: Result<JoinTarget, _> = id.parse();
        assert!(
            matches!(parsed, Ok(JoinTarget::Mesh(_))),
            "a valid id classifies as a mesh target"
        );
    }
}
