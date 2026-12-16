# nestrs-schedule

Rust 1:1 workspace port of `@nestjs/schedule`, mapped from `schedule-upstream/lib`.

The crate preserves upstream folder, file, type, class, and function names in Rust naming form while replacing npm `cron` with the Rust `cron` crate for cron expression parsing.

## Cron expressions

`CronJob` and the native scheduler accept both five-field cron expressions
(with implicit second `0`) and explicit six-field expressions. For example,
`0 0 * * *` runs at midnight and `0 0 1 * * *` runs at 01:00. Set
`CronOptions::time_zone` to `"UTC"` for UTC evaluation. These forms were
checked against `@nestjs/schedule` 6.0.0. This does not promise identical
semantics for all expressions supported by the JavaScript cron engine.
