-- migration 01a292f6-59d2-7d9b-ab88-f7ecba2c9347
-- Add optional team description shown on the Team Hub dashboard.

ALTER TABLE `teams`
  ADD COLUMN `description` TEXT NULL DEFAULT NULL AFTER `announcement`;

