Client and Activity Stream polling yields to asyncio between empty pages, including when the caller sets a zero wait.
Stream reads return only Records and resume after the last Record across empty pages.
Workflow Stream Records include a stable `workflow_task_id` across retries so readers can keep writes from completed tasks.
Local Activity Stream Producers keep their original Workflow Task ID and Activity ID across retries.
