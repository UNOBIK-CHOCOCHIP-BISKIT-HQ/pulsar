import sys
from unittest.mock import MagicMock

# Mock pulsar at import time so tests don't need the real package installed
_pulsar = MagicMock()
_pulsar.ConsumerType.Exclusive = "exclusive"
_pulsar.ConsumerType.Shared = "shared"
_pulsar.ConsumerType.Failover = "failover"
_pulsar.ConsumerType.KeyShared = "key_shared"
_pulsar.InitialPosition.Latest = "latest"
_pulsar.InitialPosition.Earliest = "earliest"
_pulsar.CompressionType.NONE = "none"
_pulsar.CompressionType.LZ4 = "lz4"
_pulsar.CompressionType.ZLib = "zlib"
_pulsar.CompressionType.ZSTD = "zstd"
_pulsar.CompressionType.SNAPPY = "snappy"
_pulsar.Result.Ok = 0
_pulsar.Timeout = TimeoutError

sys.modules["pulsar"] = _pulsar
sys.modules["pulsar._pulsar"] = MagicMock()
sys.modules["pulsar.schema"] = MagicMock()
