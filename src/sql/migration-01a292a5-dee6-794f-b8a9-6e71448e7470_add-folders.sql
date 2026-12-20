-- migration 01a292a5-dee6-794f-b8a9-6e71448e7470
-- Add team-scoped hierarchical folders for experiments and resources (items).
-- Deleting a folder sets folder_id = NULL on entries so lab records are never lost.

CREATE TABLE IF NOT EXISTS `folders` (
  `id` INT UNSIGNED NOT NULL AUTO_INCREMENT,
  `team` INT UNSIGNED NOT NULL,
  `entity_type` VARCHAR(32) NOT NULL,
  `parent_id` INT UNSIGNED NULL DEFAULT NULL,
  `name` VARCHAR(255) NOT NULL,
  `color` VARCHAR(6) NULL DEFAULT NULL,
  `position` INT UNSIGNED NOT NULL DEFAULT 0,
  `userid` INT UNSIGNED NOT NULL,
  `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `modified_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  KEY `idx_folders_team_type_parent` (`team`, `entity_type`, `parent_id`),
  CONSTRAINT `fk_folders_parent` FOREIGN KEY (`parent_id`) REFERENCES `folders` (`id`) ON DELETE CASCADE,
  CONSTRAINT `fk_folders_team` FOREIGN KEY (`team`) REFERENCES `teams` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE utf8mb4_0900_ai_ci;

ALTER TABLE `experiments`
  ADD COLUMN `folder_id` INT UNSIGNED NULL DEFAULT NULL AFTER `category`,
  ADD KEY `idx_experiments_folder_id` (`folder_id`),
  ADD CONSTRAINT `fk_experiments_folders_folder_id`
    FOREIGN KEY (`folder_id`) REFERENCES `folders` (`id`)
    ON DELETE SET NULL ON UPDATE CASCADE;

ALTER TABLE `items`
  ADD COLUMN `folder_id` INT UNSIGNED NULL DEFAULT NULL AFTER `category`,
  ADD KEY `idx_items_folder_id` (`folder_id`),
  ADD CONSTRAINT `fk_items_folders_folder_id`
    FOREIGN KEY (`folder_id`) REFERENCES `folders` (`id`)
    ON DELETE SET NULL ON UPDATE CASCADE;

