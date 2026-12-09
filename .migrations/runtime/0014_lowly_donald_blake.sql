CREATE TABLE IF NOT EXISTS `flow_artifacts` (
	`id` text PRIMARY KEY NOT NULL,
	`flow_id` text NOT NULL,
	`node_id` text,
	`kind` text NOT NULL,
	`uri` text NOT NULL,
	`sha256` text,
	`label` text,
	`created_at` integer NOT NULL,
	`deleted_at` integer,
	FOREIGN KEY (`flow_id`) REFERENCES `flow_runs`(`flow_id`) ON UPDATE no action ON DELETE cascade
);
--> statement-breakpoint
CREATE UNIQUE INDEX IF NOT EXISTS `idx_flow_artifacts_uri` ON `flow_artifacts` (`uri`);--> statement-breakpoint
CREATE INDEX IF NOT EXISTS `idx_flow_artifacts_flow` ON `flow_artifacts` (`flow_id`);