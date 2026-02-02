///
/// ## TaskScope
/// a collection of Tasks of any type.
/// when this scope is dropped all Tasks within
/// are also dropped and if they are not resolved, they
/// are cancelled.
///
pub struct TaskScope {}
