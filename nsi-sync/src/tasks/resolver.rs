use crate::{
    chan::{AsyncSender, Sender},
    tasks::TaskResult,
};

use super::{TaskError, TaskId};

///
/// ## TaskResolver
/// a mutable reference to a Task with helpers to
/// send a result or error
///
pub struct TaskResolver<T: Send + 'static> {
    id: TaskId,
    sender: Box<dyn Sender<Item = TaskResult<T>>>,
    completed: bool,
}

impl<T: Send + 'static> TaskResolver<T> {
    pub fn new<S: Sender<Item = TaskResult<T>>>(id: TaskId, sender: S) -> Self {
        Self {
            id,
            sender: Box::new(sender),
            completed: false,
        }
    }

    pub fn id(&self) -> TaskId {
        self.id
    }

    pub fn is_completed(&self) -> bool {
        self.completed
    }

    pub fn complete(mut self, value: T) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send(TaskResult::Ok(value))
            .map_err(TaskError::from)
    }

    pub fn fail<Err: ToString>(mut self, error: Err) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send(TaskResult::Err(TaskError::Custom(error.to_string())))
            .map_err(TaskError::from)
    }

    pub fn cancel(mut self) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send(TaskResult::Cancelled)
            .map_err(TaskError::from)
    }
}

impl<T: Send + 'static> TaskResolver<T> {
    pub async fn complete_async(mut self, value: T) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send_async(TaskResult::Ok(value))
            .await
            .map_err(TaskError::from)
    }

    pub async fn fail_async<Err: ToString>(mut self, error: Err) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send_async(TaskResult::Err(TaskError::Custom(error.to_string())))
            .await
            .map_err(TaskError::from)
    }

    pub async fn cancel_async(mut self) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send_async(TaskResult::Cancelled)
            .await
            .map_err(TaskError::from)
    }
}

impl<T: Send + 'static> Drop for TaskResolver<T> {
    fn drop(&mut self) {
        if !self.completed {
            // Task was dropped without completing
            // The receiver will get a channel closed error when trying to recv
            // We could log this in a production scenario
        }
    }
}
