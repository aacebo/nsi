use crate::tasks::TaskError;

pub enum TaskResult<T: Send + 'static> {
    Cancelled,
    Err(TaskError),
    Ok(T),
}

impl<T: Send + std::fmt::Debug + 'static> TaskResult<T> {
    /// Returns a wrapper that implements Debug and shows the actual value.
    pub fn as_debug(&self) -> impl std::fmt::Debug + '_ {
        struct DebugTaskResult<'a, T: Send + std::fmt::Debug + 'static>(&'a TaskResult<T>);

        impl<T: Send + std::fmt::Debug + 'static> std::fmt::Debug for DebugTaskResult<'_, T> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                match &self.0 {
                    TaskResult::Cancelled => write!(f, "TaskResult::Cancelled"),
                    TaskResult::Err(err) => f.debug_tuple("TaskResult::Err").field(err).finish(),
                    TaskResult::Ok(v) => f.debug_tuple("TaskResult::Ok").field(v).finish(),
                }
            }
        }

        DebugTaskResult(self)
    }
}

impl<T: Send + 'static> std::fmt::Debug for TaskResult<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => write!(f, "TaskResult::Cancelled"),
            Self::Err(err) => f.debug_tuple("TaskResult::Err").field(err).finish(),
            Self::Ok(_) => f.debug_tuple("TaskResult::Ok").field(&"<value>").finish(),
        }
    }
}
