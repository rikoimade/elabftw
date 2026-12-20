-- revert migration 01a292f6-59d2-7d9b-ab88-f7ecba2c9347
CALL DropColumn('teams', 'description');

