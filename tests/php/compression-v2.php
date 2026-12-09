<?php

declare(strict_types=1);

// 回归：Producer 支持全部压缩方式（none / gzip / snappy / lz4 / zstd）以及未配置时的默认值（lz4），
// 消费端都能原样解压读回。zstd 依赖构建时启用 rdkafka 的 zstd feature，缺失时注册集群即失败。
// 压缩发生在 worker 内，与 PHP 运行时无关，只用阻塞 Client。

if ($argc < 3) {
    fwrite(STDERR, "usage: compression-v2.php SOCKET TOPIC\n");
    exit(2);
}

[$script, $socket, $topic] = $argv;
$brokers = getenv('HI_KAFKA_BROKERS') ?: '127.0.0.1:9094';

$client = new Hi\Kafka\Client($socket);
// null 表示不配置 compression，走 worker 默认值。
$codecs = ['default' => null, 'none' => 'none', 'gzip' => 'gzip', 'snappy' => 'snappy', 'lz4' => 'lz4', 'zstd' => 'zstd'];

foreach ($codecs as $name => $codec) {
    $config = ['bootstrap.servers' => $brokers];
    if (null !== $codec) {
        $config['compression.type'] = $codec;
    }
    // 压缩是 Producer 级配置：每种压缩方式一个集群名，各自建立 Producer。
    $client->registerCluster("codec-{$name}", $config);

    // 足够长且可压缩，确保 batch 真正经过压缩。
    $payload = str_repeat("compressible {$name} payload ", 256);
    $result = $client->produceSync("codec-{$name}", "{$topic}-{$name}", $name, $payload, timeoutMs: 10_000);
    if (! ($result['ok'] ?? false)) {
        throw new RuntimeException("{$name}: produce failed: " . json_encode($result));
    }

    $stream = $client->consume("codec-{$name}", "compression-{$name}-" . getmypid(), ["{$topic}-{$name}"], ['auto.offset.reset' => 'earliest']);
    $message = null;
    $deadline = microtime(true) + 20;
    while (null === $message && microtime(true) < $deadline) {
        $message = $stream->next(1_000);
    }
    if (null === $message) {
        throw new RuntimeException("{$name}: message never arrived");
    }
    if ($message->value() !== $payload) {
        throw new RuntimeException("{$name}: value mismatch after decompression");
    }
    $stream->ack($message);
    $stream->close();
    echo "  {$name}: ok\n";
}

echo "★ Compression codecs v2 PASS\n";
