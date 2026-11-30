<?php

declare(strict_types=1);

namespace Engine\RuntimeBus\MySQL;

use DateMalformedStringException;
use DateTimeImmutable;
use Engine\Core\Collection\Exception\CollectionIntegrityException;
use Engine\Database\Exception\CoreDatabaseException;
use Engine\Database\MySQL\MySQLClient;
use Engine\RuntimeBus\Contract\Message\RuntimeBusDispatchedMessageInterface;
use Engine\RuntimeBus\Contract\Message\RuntimeBusMessageInterface;
use Engine\RuntimeBus\Contract\Repository\RuntimeBusChannelRepositoryInterface;
use Engine\RuntimeBus\Criteria\RuntimeBusConsumeCriteria;
use Engine\RuntimeBus\Enum\RuntimeBusDispatchedMessageStatusEnum;
use Engine\RuntimeBus\RuntimeBusDispatchedMessageInterfaceCollection;
use Engine\RuntimeBus\Exception\RuntimeBusException;
use Engine\RuntimeBus\Message\RuntimeBusDispatchedMessage;
use InvalidArgumentException;
use JsonException;

class MySQLRuntimeBusChannelRepository implements RuntimeBusChannelRepositoryInterface
{
    public function __construct(
        private string $storageTableName,
        private MySQLClient $storage,
    )
    {
    }

    /**
     * @throws CoreDatabaseException
     * @throws JsonException
     */
    public function save(
        RuntimeBusDispatchedMessageInterface $message,
    ): RuntimeBusDispatchedMessageInterface
    {
        if ($message->getId() !== '') {
            $this->storage->update(
                dataStorageName: $this->storageTableName,
                values: $this->toRow($message),
                condition: [
                    'id' => $message->getId(),
                ],
                trackChange: false,
            );

            return $message;
        }

        $id = $this->storage->insert(
            dataStorageName: $this->storageTableName,
            values: $this->toRow($message),
        );

        return new RuntimeBusDispatchedMessage(
            id: (string) $id,
            message: $message->getMessage(),
            channelName: $message->getChannelName(),
            dispatchedAt: $message->getDispatchedAt(),
            availableAt: $message->getAvailableAt(),
            touchedAt: $message->getTouchedAt(),
            consumedAt: $message->getConsumedAt(),
            status: $message->getStatus(),
            attemptCount: $message->getAttemptCount(),
            retryMaxAttempts: $message->getRetryMaxAttempts(),
            retryDelaySeconds: $message->getRetryDelaySeconds(),
            lastErrorMessage: $message->getLastErrorMessage(),
        );
    }

    /**
     * @throws CoreDatabaseException|JsonException
     */
    public function saveIfUnchanged(
        RuntimeBusDispatchedMessageInterface $expected,
        RuntimeBusDispatchedMessageInterface $updated,
    ): bool
    {
        return (bool) $this->storage->update(
            dataStorageName: $this->storageTableName,
            values: $this->toRow($updated),
            condition: [
                'id' => $expected->getId(),
                'status' => $expected->getStatus()->value,
                'attempt_count' => $expected->getAttemptCount(),
            ],
        );
    }

    /**
     * @throws CoreDatabaseException
     * @throws JsonException
     * @throws RuntimeBusException|CollectionIntegrityException|DateMalformedStringException
     */
    public function findByCriteria(
        RuntimeBusConsumeCriteria $criteria,
        ?DateTimeImmutable $processingStartedBefore = null,
    ): RuntimeBusDispatchedMessageInterfaceCollection
    {
        $conditions = [
            [
                'status' => [
                    RuntimeBusDispatchedMessageStatusEnum::pending->value,
                    RuntimeBusDispatchedMessageStatusEnum::retryScheduled->value,
                ],
                'available_at' => [
                    'operator' => '<=',
                    'value' => new DateTimeImmutable()->format('Y-m-d H:i:s'),
                ],
            ],
        ];

        if ($processingStartedBefore !== null) {
            $conditions[] = [
                'status' => RuntimeBusDispatchedMessageStatusEnum::processing->value,
                'touched_at' => [
                    'operator' => '<=',
                    'value' => $processingStartedBefore->format('Y-m-d H:i:s'),
                ],
            ];
        }

        $filters = [];
        if ($criteria->channelName !== null) {
            $filters['channel_name'] = $criteria->channelName;
        }

        if ($criteria->messageClassName !== null) {
            $filters['message_class_name'] = (string) $criteria->messageClassName;
        }

        $rows = [];
        foreach ($conditions as $condition) {
            foreach ($this->storage->select(
                dataStorageName: $this->storageTableName,
                condition: $filters + $condition,
                sort: [
                    'available_at' => 'ASC',
                    'id' => 'ASC',
                ],
                limit: $criteria->limit,
            ) ?? [] as $row) {
                $rows[$row['id']] = $row;
            }
        }

        if ($processingStartedBefore !== null) {
            usort(
                $rows,
                static fn (array $left, array $right): int => strcmp($left['available_at'], $right['available_at'])
                    ?: strnatcmp((string) $left['id'], (string) $right['id']),
            );
        }

        $messages = [];

        foreach (array_slice($rows, 0, $criteria->limit) as $row) {
            $messages[] = $this->fromRow($row);
        }

        return new RuntimeBusDispatchedMessageInterfaceCollection(...$messages);
    }

    /**
     * @throws CoreDatabaseException
     * @throws JsonException
     */
    public function update(
        RuntimeBusDispatchedMessageInterface $message,
    ): void
    {
        $this->save($message);
    }

    /**
     * @throws CoreDatabaseException
     */
    public function delete(
        RuntimeBusDispatchedMessageInterface $message,
    ): void
    {
        $this->storage->delete(
            dataStorageName: $this->storageTableName,
            condition: [
                'id' => $message->getId(),
            ],
        );
    }

    /**
     * @return array<string, mixed>
     *
     * @throws JsonException
     */
    private function toRow(RuntimeBusDispatchedMessageInterface $message): array
    {
        return [
            'channel_name' => (string) $message->getChannelName(),
            'message_class_name' => $message->getMessage()::class,
            'concurrency_key' => $message->getMessage()->getConcurrencyKey(),
            'payload' => json_encode(
                value: $message->getMessage()->toArray(),
                flags: JSON_THROW_ON_ERROR,
            ),
            'status' => $message->getStatus()->value,
            'attempt_count' => $message->getAttemptCount(),
            'retry_max_attempts' => $message->getRetryMaxAttempts(),
            'retry_delay_seconds' => $message->getRetryDelaySeconds(),
            'last_error_message' => $message->getLastErrorMessage(),
            'dispatched_at' => $message->getDispatchedAt()->format('Y-m-d H:i:s'),
            'available_at' => ($message->getAvailableAt() ?? $message->getDispatchedAt())
                ->format('Y-m-d H:i:s'),
            'touched_at' => $message->getTouchedAt()?->format('Y-m-d H:i:s'),
            'consumed_at' => $message->getConsumedAt()?->format('Y-m-d H:i:s'),
        ];
    }

    /**
     * @param array<string, mixed> $row
     *
     * @throws InvalidArgumentException
     * @throws JsonException
     * @throws RuntimeBusException|DateMalformedStringException
     */
    private function fromRow(array $row): RuntimeBusDispatchedMessageInterface
    {
        $messageClassName = (string) $row['message_class_name'];

        if (!is_a($messageClassName, RuntimeBusMessageInterface::class, true)) {
            throw new RuntimeBusException(
                message: 'Runtime bus persisted message class is invalid.',
                sourceClass: self::class,
                context: [
                    'messageClassName' => $messageClassName,
                ],
            );
        }

        $payload = json_decode(
            json: (string) $row['payload'],
            associative: true,
            flags: JSON_THROW_ON_ERROR,
        );

        if (!is_array($payload)) {
            throw new RuntimeBusException(
                message: 'Runtime bus persisted message payload is invalid.',
                sourceClass: self::class,
                context: [
                    'id' => $row['id'] ?? null,
                ],
            );
        }

        return new RuntimeBusDispatchedMessage(
            id: (string) $row['id'],
            message: $messageClassName::buildFromArray($payload),
            channelName: (string) $row['channel_name'],
            dispatchedAt: new DateTimeImmutable((string) $row['dispatched_at']),
            availableAt: new DateTimeImmutable((string) $row['available_at']),
            touchedAt: ($row['touched_at'] ?? null) === null || ($row['touched_at'] ?? null) === ''
                ? null
                : new DateTimeImmutable((string) $row['touched_at']),
            consumedAt: ($row['consumed_at'] ?? null) === null || ($row['consumed_at'] ?? null) === ''
                ? null
                : new DateTimeImmutable((string) $row['consumed_at']),
            status: RuntimeBusDispatchedMessageStatusEnum::from((string) $row['status']),
            attemptCount: (int) $row['attempt_count'],
            retryMaxAttempts: (int) ($row['retry_max_attempts'] ?? 3),
            retryDelaySeconds: (int) ($row['retry_delay_seconds'] ?? 60),
            lastErrorMessage: $row['last_error_message'] === null
                ? null
                : (string) $row['last_error_message'],
        );
    }
}
