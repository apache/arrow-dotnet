// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Apache.Arrow.Tests
{
    /// <summary>
    /// Seekable stream that retains small writes (headers, padding, footers, small batches)
    /// and skips storing large body buffers so tests can exercise multi-GiB IPC messages
    /// without allocating multi-GiB output memory.
    /// </summary>
    internal sealed class SparseCaptureStream : Stream
    {
        private readonly struct CapturedRange
        {
            public readonly long Start;
            public readonly byte[] Data;

            public long End => Start + Data.Length;

            public CapturedRange(long start, byte[] data)
            {
                Start = start;
                Data = data;
            }
        }

        private readonly int _captureThreshold;
        private readonly List<CapturedRange> _ranges = new List<CapturedRange>();
        private long _position;
        private long _length;
        private long _largeBytesWritten;

        public SparseCaptureStream(int captureThreshold = 1024 * 1024)
        {
            _captureThreshold = captureThreshold;
        }

        public long LargeBytesWritten => _largeBytesWritten;

        public override bool CanRead => true;
        public override bool CanSeek => true;
        public override bool CanWrite => true;
        public override long Length => _length;

        public override long Position
        {
            get => _position;
            set
            {
                if (value < 0)
                {
                    throw new ArgumentOutOfRangeException(nameof(value));
                }
                _position = value;
            }
        }

        public override void Flush()
        {
        }

        public override long Seek(long offset, SeekOrigin origin)
        {
            long newPosition = origin switch
            {
                SeekOrigin.Begin => offset,
                SeekOrigin.Current => _position + offset,
                SeekOrigin.End => _length + offset,
                _ => throw new ArgumentOutOfRangeException(nameof(origin))
            };

            if (newPosition < 0)
            {
                throw new IOException("Attempted to seek before the beginning of the stream.");
            }

            _position = newPosition;
            return _position;
        }

        public override void SetLength(long value)
        {
            throw new NotSupportedException();
        }

        public override void Write(byte[] buffer, int offset, int count)
        {
            WriteCore(buffer.AsSpan(offset, count));
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            WriteCore(buffer.AsSpan(offset, count));
            return Task.CompletedTask;
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            return ReadCore(buffer.AsSpan(offset, count));
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            return Task.FromResult(ReadCore(buffer.AsSpan(offset, count)));
        }

#if NET5_0_OR_GREATER
        public override void Write(ReadOnlySpan<byte> buffer)
        {
            WriteCore(buffer);
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            WriteCore(buffer.Span);
            return default;
        }

        public override int Read(Span<byte> buffer)
        {
            return ReadCore(buffer);
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            return new ValueTask<int>(ReadCore(buffer.Span));
        }
#endif

        public byte[] ReadBytesAt(long position, int count)
        {
            byte[] result = new byte[count];
            long savedPosition = _position;
            try
            {
                _position = position;
                int bytesRead = ReadCore(result);
                if (bytesRead != count)
                {
                    throw new EndOfStreamException($"Expected {count} bytes at position {position}, got {bytesRead}.");
                }
                return result;
            }
            finally
            {
                _position = savedPosition;
            }
        }

        private void WriteCore(ReadOnlySpan<byte> buffer)
        {
            if (buffer.Length == 0)
            {
                return;
            }

            if (_position != _length)
            {
                throw new NotSupportedException("SparseCaptureStream only supports sequential writes.");
            }

            if (buffer.Length < _captureThreshold)
            {
                _ranges.Add(new CapturedRange(_position, buffer.ToArray()));
            }
            else
            {
                _largeBytesWritten += buffer.Length;
            }

            _position += buffer.Length;
            _length = _position;
        }

        private int ReadCore(Span<byte> destination)
        {
            if (destination.Length == 0 || _position >= _length)
            {
                return 0;
            }

            int totalRead = 0;
            while (totalRead < destination.Length && _position < _length)
            {
                int rangeIndex = FindRange(_position);
                if (rangeIndex < 0)
                {
                    throw new InvalidOperationException(
                        $"Attempted to read uncaptured large body range at position {_position}.");
                }

                CapturedRange range = _ranges[rangeIndex];
                int offsetInRange = (int)(_position - range.Start);
                int toCopy = Math.Min(destination.Length - totalRead, range.Data.Length - offsetInRange);
                range.Data.AsSpan(offsetInRange, toCopy).CopyTo(destination.Slice(totalRead, toCopy));
                totalRead += toCopy;
                _position += toCopy;
            }

            return totalRead;
        }

        private int FindRange(long position)
        {
            int low = 0;
            int high = _ranges.Count - 1;
            while (low <= high)
            {
                int mid = low + ((high - low) / 2);
                CapturedRange range = _ranges[mid];
                if (position < range.Start)
                {
                    high = mid - 1;
                }
                else if (position >= range.End)
                {
                    low = mid + 1;
                }
                else
                {
                    return mid;
                }
            }

            return -1;
        }
    }
}
