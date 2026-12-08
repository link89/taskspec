# Change Log

## v0.0.10.dev2
- workaround pypi dupilcate issue

## v0.0.10.dev1
- expose the absolute executor task directory as full_task_dir in task lookup responses and the TaskData OpenAPI schema
- default full_task_dir to an empty string for compatibility with existing task records

## v0.0.10.dev0
- introduce a Run protocol for runner execution targets
- separate Worker from Task while preserving existing metadata and HTTP APIs
- add regression tests for execution roles and legacy record compatibility

## v0.0.9
- don't polling worker pool tasks

## v0.0.8
- support wait for task completion with timeout for get_task endpoint

## v0.0.7
- refine logs

## v0.0.6
- refine logs

## v0.0.5
- bugfix: wrong task state of slurm job
- bugfix: return 404 if file is not found

## v0.0.4
- refine get_task_file
- provide constants endpoint

## v0.0.3
- support elastic scale up
- support read file with offset

## v0.0.2
- add command line entry

## v0.0.1

### Features
- **Execution Systems**: Support for "On-Demand" and "Worker Pool" task execution modes.
- **Task Management**: Lifecycle tracking with IDLE, SUBMITTED, SUCCEEDED, FAILED, and ERROR states.
- **Connectors**:
    - **Local**: Execute tasks on the local filesystem.
    - **SSH**: Remote execution and file management via SSH/SFTP.
- **Slurm Integration**: Built-in support for submitting and monitoring jobs on Slurm clusters.
- **Idempotency**: Support for `idempotent_key` to ensure safe, repeated task submissions.
- **API**: FastAPI-based service providing endpoints for task management, file access, and worker pool queues.
- **Security**: Bearer token authentication for API access control.
- **CLI Tool**: Command-line interface for server management and auth configuration.
- **Configuration**: YAML-based specification for executors, runners, and task environments.
