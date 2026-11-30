<?php

declare(strict_types=1);

namespace Engine\RuntimeBus\MySQL;

use Engine\Database\Exception\CoreDatabaseException;
use Engine\Database\MySQL\MySQLClient;
use Engine\RuntimeBus\Contract\Storage\RuntimeBusStorageInitializerInterface;

class MySQLRuntimeBusStorageInitializer implements RuntimeBusStorageInitializerInterface
{
    public function __construct(
        private string $storageTableName,
        private MySQLClient $storage,
    )
    {
    }

    /**
     * @throws CoreDatabaseException
     */
    public function isInitialized(): bool
    {
        return $this->storage->isDataStorageExists($this->storageTableName);
    }

    /**
     * @throws CoreDatabaseException
     */
    public function initialize(): void
    {
        $quotedStorageTableName = '`' . str_replace('`', '``', $this->storageTableName) . '`';

        if ($this->isInitialized()) {
            if (
                $this->storage->query(
                    'SHOW COLUMNS FROM ' . $quotedStorageTableName . " LIKE 'retry_max_attempts'",
                ) === null
            ) {
                $this->storage->query(
                    'ALTER TABLE '
                    . $quotedStorageTableName
                    . ' ADD COLUMN `retry_max_attempts` INT NOT NULL DEFAULT 3 AFTER `attempt_count`'
                );
            }

            if (
                $this->storage->query(
                    'SHOW COLUMNS FROM ' . $quotedStorageTableName . " LIKE 'retry_delay_seconds'",
                ) === null
            ) {
                $this->storage->query(
                    'ALTER TABLE '
                    . $quotedStorageTableName
                    . ' ADD COLUMN `retry_delay_seconds` INT NOT NULL DEFAULT 60 AFTER `retry_max_attempts`'
                );
            }

            return;
        }

        $this->storage->query(
            'CREATE TABLE IF NOT EXISTS '
            . $quotedStorageTableName
            . ' ('
            . '`id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,'
            . '`channel_name` VARCHAR(255) NOT NULL,'
            . '`message_class_name` VARCHAR(255) NOT NULL,'
            . '`concurrency_key` VARCHAR(255) NOT NULL,'
            . '`payload` JSON NOT NULL,'
            . '`status` VARCHAR(32) NOT NULL,'
            . '`attempt_count` INT NOT NULL DEFAULT 0,'
            . '`retry_max_attempts` INT NOT NULL DEFAULT 3,'
            . '`retry_delay_seconds` INT NOT NULL DEFAULT 60,'
            . '`last_error_message` TEXT NULL,'
            . '`dispatched_at` DATETIME NOT NULL,'
            . '`available_at` DATETIME NOT NULL,'
            . '`touched_at` DATETIME NULL,'
            . '`consumed_at` DATETIME NULL,'
            . 'INDEX `runtime_bus_available_idx` (`status`, `available_at`),'
            . 'INDEX `runtime_bus_message_idx` (`message_class_name`),'
            . 'INDEX `runtime_bus_channel_idx` (`channel_name`),'
            . 'INDEX `runtime_bus_concurrency_idx` (`concurrency_key`)'
            . ') ENGINE=InnoDB DEFAULT CHARSET=utf8mb4'
        );
    }
}
