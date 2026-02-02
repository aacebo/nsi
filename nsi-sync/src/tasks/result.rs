use crate::tasks::TaskError;

pub enum TaskResult<T: Send + 'static> {
    Cancelled,
    Error(TaskError),
    Ok(T),
}

impl<T: Send + 'static> TaskResult<T> {
    pub fn is_cancelled(&self) -> bool {
        match self {
            Self::Cancelled => true,
            _ => false,
        }
    }

    pub fn is_error(&self) -> bool {
        match self {
            Self::Error(_) => true,
            _ => false,
        }
    }

    pub fn is_ok(&self) -> bool {
        match self {
            Self::Ok(_) => true,
            _ => false,
        }
    }
}

impl<T: Send + 'static> std::fmt::Debug for TaskResult<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => write!(f, "TaskResult::Cancelled"),
            Self::Error(err) => f.debug_tuple("TaskResult::Err").field(err).finish(),
            Self::Ok(_) => f.debug_tuple("TaskResult::Ok").field(&"<value>").finish(),
        }
    }
}
