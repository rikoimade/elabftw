-- revert migration 01a292a5-dee6-794f-b8a9-6e71448e7470
CALL DropFK('items', 'fk_items_folders_folder_id');
CALL DropIdx('items', 'idx_items_folder_id');
CALL DropColumn('items', 'folder_id');

CALL DropFK('experiments', 'fk_experiments_folders_folder_id');
CALL DropIdx('experiments', 'idx_experiments_folder_id');
CALL DropColumn('experiments', 'folder_id');

DROP TABLE IF EXISTS `folders`;

