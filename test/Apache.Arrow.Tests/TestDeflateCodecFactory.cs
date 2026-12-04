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
using System.IO;
using System.IO.Compression;
using Apache.Arrow.Ipc;

namespace Apache.Arrow.Tests
{
    /// <summary>
    /// Compresses with Deflate, whatever codec type is requested. When incompressible, its
    /// output is always larger than its input, so the writer stores buffers uncompressed and
    /// the reader never decompresses one.
    /// </summary>
    internal sealed class TestDeflateCodecFactory : ICompressionCodecFactory
    {
        public bool Incompressible { get; set; }

        public ICompressionCodec CreateCodec(CompressionCodecType compressionCodecType) => new DeflateCodec(Incompressible);

        public ICompressionCodec CreateCodec(CompressionCodecType compressionCodecType, int? compressionLevel) => new DeflateCodec(Incompressible);

        private sealed class DeflateCodec : ICompressionCodec
        {
            private readonly bool _incompressible;

            public DeflateCodec(bool incompressible)
            {
                _incompressible = incompressible;
            }

            public void Compress(ReadOnlyMemory<byte> source, Stream destination)
            {
                if (_incompressible)
                {
                    destination.Write(new byte[source.Length + 1], 0, source.Length + 1);
                    return;
                }

                using var deflate = new DeflateStream(destination, CompressionLevel.Fastest, leaveOpen: true);
                deflate.Write(source.ToArray(), 0, source.Length);
            }

            public int Decompress(ReadOnlyMemory<byte> source, Memory<byte> destination)
            {
                if (_incompressible)
                {
                    // Empty buffers are still passed here, with an uncompressed length of zero
                    if (!destination.IsEmpty)
                    {
                        throw new InvalidOperationException("Nothing was compressed, so nothing should be decompressed.");
                    }
                    return 0;
                }

                using var deflate = new DeflateStream(new MemoryStream(source.ToArray()), CompressionMode.Decompress);
                byte[] output = new byte[destination.Length];
                int total = 0;
                int read;
                while (total < output.Length && (read = deflate.Read(output, total, output.Length - total)) > 0)
                {
                    total += read;
                }
                if (deflate.ReadByte() != -1)
                {
                    throw new InvalidDataException("The decompressed data is larger than the destination.");
                }
                output.AsSpan(0, total).CopyTo(destination.Span);
                return total;
            }

            public void Dispose()
            {
            }
        }
    }
}
