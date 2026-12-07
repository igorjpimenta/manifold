CREATE TABLE `cron_jobs` (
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
CREATE UNIQUE INDEX `idx_cron_jobs_pipeline_name` ON `cron_jobs` (`pipeline_id`,`name`);--> statement-breakpoint
CREATE INDEX `idx_cron_jobs_next` ON `cron_jobs` (`enabled`,`next_run_at`);--> statement-breakpoint
CREATE TABLE `cron_ticks` (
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
CREATE UNIQUE INDEX `idx_cron_ticks_job_window` ON `cron_ticks` (`job_id`,`scheduled_at`);--> statement-breakpoint
CREATE INDEX `idx_cron_ticks_job` ON `cron_ticks` (`job_id`);--> statement-breakpoint
PRAGMA foreign_keys=OFF;--> statement-breakpoint
CREATE TABLE `__new_flow_node_executions` (
	`id` text PRIMARY KEY NOT NULL,
	`invocation_id` text NOT NULL,
	`entered_at` integer NOT NULL,
	`exited_at` integer NOT NULL,
	`kind` text NOT NULL,
	FOREIGN KEY (`invocation_id`) REFERENCES `flow_node_invocations`(`id`) ON UPDATE no action ON DELETE cascade
);
--> statement-breakpoint
INSERT INTO `__new_flow_node_executions`("id", "invocation_id", "entered_at", "exited_at", "kind") SELECT "id", "invocation_id", "entered_at", "exited_at", "kind" FROM `flow_node_executions`;--> statement-breakpoint
DROP TABLE `flow_node_executions`;--> statement-breakpoint
ALTER TABLE `__new_flow_node_executions` RENAME TO `flow_node_executions`;--> statement-breakpoint
PRAGMA foreign_keys=ON;--> statement-breakpoint
CREATE INDEX `idx_fne_invocation` ON `flow_node_executions` (`invocation_id`);--> statement-breakpoint
CREATE INDEX `idx_fne_exited` ON `flow_node_executions` (`exited_at`);