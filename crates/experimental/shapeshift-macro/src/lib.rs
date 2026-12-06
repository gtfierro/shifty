//! Shapeshift macro layer: the kernel builder.
//!
//! **Experimental**: this crate may change in any release, without a
//! deprecation period. It is part of the implementation of
//! [`shifty-experimental`](https://docs.rs/shifty-experimental), the entry
//! point for Shapeshift (`shifty_experimental::shapeshift`): depend on that
//! instead.
//!
//! Shapeshift is a small text language for RDF validation rules that compiles
//! to shifty's shape algebra. This crate owns everything between the AST and
//! the arena:
//!
//! - [`ast`] — the serializable AST, the interchange format between layers.
//! - [`mod@build`] — two-phase construction of named shapes, template expansion
//!   with inferred parameter sorts, provenance, and build-time admission.
//! - [`groups`] — path aliases and field groups, rewritten into field lines.
//! - [`display`] — AST back to canonical text (the formatter's back half).
//! - [`diagnostic`] — build-time diagnostics shared by every layer.
//! - [`vocab`] — vocabulary index from imported ontologies.
//!
//! Nothing here defines a constraint of its own: every construct bottoms out
//! in an arena `Shape` built with shifty's smart constructors.

pub mod args;
pub mod ast;
pub mod build;
pub mod diagnostic;
pub mod display;
pub mod groups;
pub mod vocab;

pub use build::{
    Binding, BuildOutput, Expansion, ModuleUnit, Portability, Program, RdfUnit, Sort, build,
    build_module, class_path,
};
pub use diagnostic::{Diagnostic, Level};
pub use vocab::Vocabulary;
