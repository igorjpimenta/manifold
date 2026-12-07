CREATE TABLE IF NOT EXISTS `cron_jobs` (
	`id` text PRIMARY KEY NOT NULL,
	`pipeline_id` text,
	`name` text NOT NULL,
	`cron_expr` text NOT NULL,
	`timezone` text DEFAULT 'UTC' NOT NULL,
	`enabled` integer DEFAULT 1 NOT NULL,
	`args_json` text DEFAULT '{}' NOT NULL,
	`catchup_policy` text DEFAULT 'skip' NOT NULL,
	`miss_grace_s` integer DEFAULT 300 NOT NULL,
	`next_run_at` integer,
	`last_tick_at` integer,
	`last_status` text,
	`created_at` integer NOT NULL,
	`updated_at` integer NOT NULL,
	FOREIGN KEY (`pipeline_id`) REFERENCES `pipelines`(`id`) ON UPDATE no action ON DELETE set null
);
--> statement-breakpoint
CREATE UNIQUE INDEX IF NOT EXISTS `idx_cron_jobs_pipeline_name` ON `cron_jobs` (`pipeline_id`,`name`);--> statement-breakpoint
CREATE INDEX IF NOT EXISTS `idx_cron_jobs_next` ON `cron_jobs` (`enabled`,`next_run_at`);--> statement-breakpoint
CREATE TABLE IF NOT EXISTS `cron_ticks` (
	`id` text PRIMARY KEY NOT NULL,
	`job_id` text NOT NULL,
	`scheduled_at` integer NOT NULL,
	`status` text NOT NULL,
	`flow_id` text,
	`reason` text,
	`decided_at` integer NOT NULL,
	FOREIGN KEY (`job_id`) REFERENCES `cron_jobs`(`id`) ON UPDATE no action ON DELETE cascade
);
--> statement-breakpoint
CREATE UNIQUE INDEX IF NOT EXISTS `idx_cron_ticks_job_window` ON `cron_ticks` (`job_id`,`scheduled_at`);--> statement-breakpoint
CREATE INDEX IF NOT EXISTS `idx_cron_ticks_job` ON `cron_ticks` (`job_id`);