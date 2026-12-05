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
using System.Buffers;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow.Flatbuf;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using Google.FlatBuffers;
using Type = System.Type;

namespace Apache.Arrow.Ipc
{
    internal abstract class ArrowReaderImplementation : IDisposable
    {
        public Schema Schema
        {
            get
            {
                if (!HasReadSchema)
                {
                    ReadSchema();
                }
                return _schema;
            }
        }

        protected internal bool HasReadSchema => _schema != null;

        private protected DictionaryMemo _dictionaryMemo;
        private protected DictionaryMemo DictionaryMemo => _dictionaryMemo ??= new DictionaryMemo();
        private protected readonly MemoryAllocator _allocator;
        private readonly ICompressionCodecFactory _compressionCodecFactory;
        private protected readonly ExtensionTypeRegistry _extensionRegistry;
        private protected Schema _schema;

        private protected ArrowReaderImplementation() : this(null, null)
        { }

        private protected ArrowReaderImplementation(MemoryAllocator allocator, ICompressionCodecFactory compressionCodecFactory)
            : this(allocator, compressionCodecFactory, null)
        { }

        private protected ArrowReaderImplementation(MemoryAllocator allocator, ICompressionCodecFactory compressionCodecFactory, ExtensionTypeRegistry extensionRegistry)
        {
            _allocator = allocator ?? MemoryAllocator.Default.Value;
            _compressionCodecFactory = compressionCodecFactory;
            _extensionRegistry = extensionRegistry ?? ExtensionTypeRegistry.Default;
        }

        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (disposing)
            {
                // Batches already read hold their own references to the dictionaries they use.
                _dictionaryMemo?.DisposeOwnedDictionaries();
            }
        }

        public abstract ValueTask<Schema> ReadSchemaAsync(CancellationToken cancellationToken);
        public abstract void ReadSchema();

        public abstract ValueTask<RecordBatch> ReadNextRecordBatchAsync(CancellationToken cancellationToken);
        public abstract RecordBatch ReadNextRecordBatch();

        /// <summary>
        /// Custom metadata from the most recently read RecordBatch Message, if any.
        /// </summary>
        internal IReadOnlyDictionary<string, string> LastBatchCustomMetadata { get; private protected set; }

        internal static T ReadMessage<T>(ByteBuffer bb)
            where T : struct, IFlatbufferObject
        {
            Type returnType = typeof(T);
            Flatbuf.Message msg = Flatbuf.Message.GetRootAsMessage(bb);

            if (MatchEnum(msg.HeaderType, returnType))
            {
                return msg.Header<T>().Value;
            }
            else
            {
                throw new Exception($"Requested type '{returnType.Name}' " +
                                    $"did not match type found at offset => '{msg.HeaderType}'");
            }
        }

        private static bool MatchEnum(Flatbuf.MessageHeader messageHeader, Type flatBuffType)
        {
            switch (messageHeader)
            {
                case Flatbuf.MessageHeader.RecordBatch:
                    return flatBuffType == typeof(Flatbuf.RecordBatch);
                case Flatbuf.MessageHeader.DictionaryBatch:
                    return flatBuffType == typeof(Flatbuf.DictionaryBatch);
                case Flatbuf.MessageHeader.Schema:
                    return flatBuffType == typeof(Flatbuf.Schema);
                case Flatbuf.MessageHeader.Tensor:
                    return flatBuffType == typeof(Flatbuf.Tensor);
                case Flatbuf.MessageHeader.NONE:
                    throw new ArgumentException("MessageHeader NONE has no matching flatbuf types", nameof(messageHeader));
                default:
                    throw new ArgumentException($"Unexpected MessageHeader value", nameof(messageHeader));
            }
        }

        /// <summary>
        /// Create a record batch or dictionary batch from Flatbuf.Message.
        /// </summary>
        /// <remarks>
        /// <para>
        /// This method adds data to _dictionaryMemo and returns null when the message type is DictionaryBatch.
        /// </para>
        /// <para>
        /// Takes ownership of <paramref name="memoryOwner"/>, the message body: it either passes it
        /// to the result or releases it, including when the message cannot be read.
        /// </para>
        /// </remarks>
        /// <returns>
        /// The record batch when the message type is RecordBatch.
        /// Null when the message type is not RecordBatch.
        /// </returns>
        protected RecordBatch CreateArrowObjectFromMessage(
            Flatbuf.Message message, ByteBuffer bodyByteBuffer, IMemoryOwner<byte> memoryOwner)
        {
            bool bodyKept = false;
            try
            {
                switch (message.HeaderType)
                {
                    case Flatbuf.MessageHeader.Schema:
                        // TODO: Read schema and verify equality?
                        break;
                    case Flatbuf.MessageHeader.DictionaryBatch:
                        Flatbuf.DictionaryBatch dictionaryBatch = message.Header<Flatbuf.DictionaryBatch>().Value;
                        // Takes ownership of the body, including on failure.
                        bodyKept = true;
                        ReadDictionaryBatch(message.Version, dictionaryBatch, bodyByteBuffer, memoryOwner);
                        break;
                    case Flatbuf.MessageHeader.RecordBatch:
                        Flatbuf.RecordBatch rb = message.Header<Flatbuf.RecordBatch>().Value;
                        if (rb.Length < 0 || rb.Length > int.MaxValue)
                        {
                            throw new InvalidDataException(
                                $"Cannot read batch. Message body of {rb.Length} rows is out of range.");
                        }

                        // Read the metadata first: the arrays can hold decompressed buffers, which
                        // nothing would release if reading the metadata failed after them.
                        IReadOnlyDictionary<string, string> metadata = ReadMessageCustomMetadata(message);
                        // Takes ownership of the body, including on failure.
                        bodyKept = true;
                        RecordBatch batch = ReadRecordBatch(message.Version, rb, bodyByteBuffer, memoryOwner);
                        LastBatchCustomMetadata = metadata;
                        return batch;
                    default:
                        // NOTE: Skip unsupported message type
                        Debug.WriteLine($"Skipping unsupported message type '{message.HeaderType}'");
                        break;
                }

                return null;
            }
            finally
            {
                // Release a body that no result refers to: one whose message has no use for it,
                // or one that could not be read.
                if (!bodyKept)
                {
                    memoryOwner?.Dispose();
                }
            }
        }

        private static IReadOnlyDictionary<string, string> ReadMessageCustomMetadata(Flatbuf.Message message)
        {
            Dictionary<string, string> metadata = message.CustomMetadataLength > 0
                ? new Dictionary<string, string>(message.CustomMetadataLength) : null;
            for (int i = 0; i < message.CustomMetadataLength; i++)
            {
                Flatbuf.KeyValue keyValue = message.CustomMetadata(i).GetValueOrDefault();

                metadata[keyValue.Key] = keyValue.Value;
            }

            return metadata;
        }

        /// <summary>
        /// Decode a schema message, registering any dictionary-encoded fields in the
        /// reader's DictionaryMemo so subsequent dictionary batches can be resolved.
        /// </summary>
        protected Schema ReadSchemaFromMessage(ByteBuffer schemaBuffer)
        {
            return MessageSerializer.GetSchema(ReadMessage<Flatbuf.Schema>(schemaBuffer), ref _dictionaryMemo, _extensionRegistry);
        }

        internal static ByteBuffer CreateByteBuffer(ReadOnlyMemory<byte> buffer)
        {
            return new ByteBuffer(new ReadOnlyMemoryBufferAllocator(buffer), 0);
        }

        /// <summary>
        /// Builds a record batch whose buffers hold references to the message body, so that anything
        /// that shares them, such as a slice, a retained array or an exported array, keeps the body
        /// alive after the batch is disposed. The batch holds no reference of its own: the body is
        /// released along with the last buffer that refers to it.
        /// </summary>
        /// <param name="memoryOwner">
        /// The message body, of which this takes ownership, including on failure.
        /// </param>
        private RecordBatch ReadRecordBatch(
            MetadataVersion version,
            Flatbuf.RecordBatch recordBatch,
            ByteBuffer bodyByteBuffer,
            IMemoryOwner<byte> memoryOwner)
        {
            MessageBody body = memoryOwner == null ? null : new MessageBody(memoryOwner, _allocator.Lifetime);
            try
            {
                List<IArrowArray> arrays = BuildArrays(version, Schema, bodyByteBuffer, recordBatch, body);
                return new RecordBatch(Schema, memoryOwner: null, arrays, (int)recordBatch.Length);
            }
            finally
            {
                // Each buffer that views the body holds its own reference to it. A compressed body
                // is viewed only by buffers stored uncompressed, so it is often released here.
                body?.Release();
            }
        }

        private void ReadDictionaryBatch(
            MetadataVersion version,
            Flatbuf.DictionaryBatch dictionaryBatch,
            ByteBuffer bodyByteBuffer,
            IMemoryOwner<byte> memoryOwner)
        {
            // The dictionary is shared by every batch that uses it and can outlive both the reader
            // and the dictionaries that replace it, so its buffers hold references to the body.
            MessageBody body = memoryOwner == null ? null : new MessageBody(memoryOwner, _allocator.Lifetime);
            IList<IArrowArray> arrays = null;
            try
            {
                long id = dictionaryBatch.Id;
                IArrowType valueType = DictionaryMemo.GetDictionaryType(id);
                Flatbuf.RecordBatch? recordBatch = dictionaryBatch.Data;

                if (!recordBatch.HasValue)
                {
                    throw new InvalidDataException("Dictionary must contain RecordBatch");
                }

                Field valueField = new Field("dummy", valueType, true);
                var schema = new Schema(new[] { valueField }, default);
                arrays = BuildArrays(version, schema, bodyByteBuffer, recordBatch.Value, body);

                if (arrays.Count != 1)
                {
                    throw new InvalidDataException("Dictionary record batch must contain only one field");
                }

                // The memo takes ownership of the dictionary, including on failure.
                IArrowArray dictionary = arrays[0];
                arrays = null;
                if (dictionaryBatch.IsDelta)
                {
                    DictionaryMemo.AddOwnedDeltaDictionary(id, dictionary, _allocator);
                }
                else
                {
                    DictionaryMemo.ReplaceOwnedDictionary(id, dictionary);
                }
            }
            catch
            {
                if (arrays != null)
                {
                    foreach (IArrowArray array in arrays)
                    {
                        array.Dispose();
                    }
                }
                throw;
            }
            finally
            {
                // The dictionary's buffers hold their own references to the body.
                body?.Release();
            }
        }

        private List<IArrowArray> BuildArrays(
            MetadataVersion version,
            Schema schema,
            ByteBuffer messageBuffer,
            Flatbuf.RecordBatch recordBatchMessage,
            MessageBody body = null)
        {
            var arrays = new List<IArrowArray>(recordBatchMessage.NodesLength);

            if (recordBatchMessage.NodesLength == 0)
            {
                return arrays;
            }

            using var bufferCreator = GetBufferCreator(recordBatchMessage.Compression, body);
            var recordBatchEnumerator = new RecordBatchEnumerator(in recordBatchMessage);
            int schemaFieldIndex = 0;
            ArrayData pending = null;
            try
            {
                do
                {
                    Field field = schema.GetFieldByIndex(schemaFieldIndex++);
                    Flatbuf.FieldNode fieldNode = recordBatchEnumerator.CurrentNode;

                    pending = LoadField(version, ref recordBatchEnumerator, field, in fieldNode, messageBuffer, bufferCreator);
                    arrays.Add(ArrowArrayFactory.BuildArray(pending));
                    pending = null;
                } while (recordBatchEnumerator.MoveNextNode());
            }
            catch
            {
                // Fields already read can hold decompressed buffers, which nothing else owns yet.
                pending?.Dispose();
                foreach (IArrowArray array in arrays)
                {
                    array.Dispose();
                }
                throw;
            }

            return arrays;
        }

        /// <param name="body">
        /// The shared message body when the buffers must hold references to it, or null to view the
        /// body directly.
        /// </param>
        private IBufferCreator GetBufferCreator(BodyCompression? compression, MessageBody body)
        {
            if (!compression.HasValue)
            {
                return body == null ? NoOpBufferCreator.Instance : new NoOpBufferCreator(body);
            }

            var method = compression.Value.Method;
            if (method != BodyCompressionMethod.BUFFER)
            {
                throw new NotImplementedException($"Compression method {method} is not supported");
            }

            var codec = compression.Value.Codec;
            if (_compressionCodecFactory == null)
            {
                throw new Exception(
                    $"Body is compressed with codec {codec} but no {nameof(ICompressionCodecFactory)} has been configured to decompress buffers");
            }
            var decompressor = codec switch
            {
                Apache.Arrow.Flatbuf.CompressionType.LZ4_FRAME => _compressionCodecFactory.CreateCodec(CompressionCodecType.Lz4Frame),
                Apache.Arrow.Flatbuf.CompressionType.ZSTD => _compressionCodecFactory.CreateCodec(CompressionCodecType.Zstd),
                _ => throw new NotImplementedException($"Compression codec {codec} is not supported")
            };
            return new DecompressingBufferCreator(decompressor, _allocator, body);
        }

        private ArrayData LoadField(
            MetadataVersion version,
            ref RecordBatchEnumerator recordBatchEnumerator,
            Field field,
            in Flatbuf.FieldNode fieldNode,
            ByteBuffer bodyData,
            IBufferCreator bufferCreator)
        {
            if (fieldNode.Length < 0 || fieldNode.Length > int.MaxValue)
            {
                throw new InvalidDataException($"Field length of {fieldNode.Length} must be >= 0 and <= {int.MaxValue}");
            }

            if (fieldNode.NullCount < 0 || fieldNode.NullCount > int.MaxValue)
            {
                throw new InvalidDataException($"Null count of {fieldNode.NullCount} must be >= 0 and <= {int.MaxValue}");
            }

            int fieldLength = (int)fieldNode.Length;
            int fieldNullCount = (int)fieldNode.NullCount;

            int buffers;
            IArrowType storageType = Types.ArrowTypeExtensions.GetStorageType(field.DataType);
            switch (storageType.TypeId)
            {
                case ArrowTypeId.Null:
                    return new ArrayData(field.DataType, fieldLength, fieldNullCount, 0, System.Array.Empty<ArrowBuffer>());
                case ArrowTypeId.RunEndEncoded:
                    if (fieldNullCount != 0)
                    {
                        // REE arrays have no top-level validity bitmap, so the field node's
                        // null count must be 0. A non-zero value would produce an ArrayData
                        // whose NullCount != 0 with zero buffers, leading to IndexOutOfRange
                        // when consumers later access the (nonexistent) validity bitmap.
                        throw new InvalidDataException(
                            $"Run-end encoded array field node has non-zero null count ({fieldNullCount}); REE arrays have no top-level validity bitmap and must report null count 0.");
                    }
                    buffers = 0;
                    break;
                case ArrowTypeId.Union:
                    if (version < MetadataVersion.V5)
                    {
                        if (fieldNullCount > 0)
                        {
                            if (recordBatchEnumerator.CurrentBuffer.Length > 0)
                            {
                                // With older metadata we can get a validity bitmap. Fixing up union data is hard,
                                // so we will just quit.
                                throw new NotSupportedException("Cannot read pre-1.0.0 Union array with top-level validity bitmap");
                            }
                        }
                        recordBatchEnumerator.MoveNextBuffer();
                    }
                    buffers = ((UnionType)storageType).Mode == Types.UnionMode.Dense ? 2 : 1;
                    break;
                case ArrowTypeId.Struct:
                case ArrowTypeId.FixedSizeList:
                    buffers = 1;
                    break;
                case ArrowTypeId.String:
                case ArrowTypeId.Binary:
                case ArrowTypeId.LargeString:
                case ArrowTypeId.LargeBinary:
                case ArrowTypeId.ListView:
                case ArrowTypeId.LargeListView:
                    buffers = 3;
                    break;
                case ArrowTypeId.StringView:
                case ArrowTypeId.BinaryView:
                    buffers = checked((int)(2 + recordBatchEnumerator.CurrentVariadicCount));
                    recordBatchEnumerator.MoveNextVariadicCount();
                    break;
                default:
                    buffers = 2;
                    break;
            }

            ArrowBuffer[] arrowBuff = new ArrowBuffer[buffers];
            ArrayData[] children = null;
            try
            {
                for (int i = 0; i < buffers; i++)
                {
                    arrowBuff[i] = BuildArrowBuffer(bodyData, recordBatchEnumerator.CurrentBuffer, bufferCreator);
                    recordBatchEnumerator.MoveNextBuffer();
                }

                children = GetChildren(version, ref recordBatchEnumerator, field, bodyData, bufferCreator);

                IArrowArray dictionary = null;
                if (storageType.TypeId == ArrowTypeId.Dictionary)
                {
                    long id = DictionaryMemo.GetId(field);
                    dictionary = DictionaryMemo.GetDictionary(id);
                }

                // Each batch holds its own reference to the dictionary. The reader holds another, which it
                // releases when the dictionary is replaced or the reader is disposed.
                return new ArrayData(field.DataType, fieldLength, fieldNullCount, 0, arrowBuff, children, dictionary?.Data.Retain());
            }
            catch
            {
                // Release what was built before the failure, such as decompressed buffers. Entries
                // not yet built are default buffers, which own nothing.
                foreach (ArrowBuffer buffer in arrowBuff)
                {
                    buffer.Dispose();
                }
                ReleasePartiallyRead(children);
                throw;
            }
        }

        private ArrayData[] GetChildren(
            MetadataVersion version,
            ref RecordBatchEnumerator recordBatchEnumerator,
            Field field,
            ByteBuffer bodyData,
            IBufferCreator bufferCreator)
        {
            IArrowType dataType = Types.ArrowTypeExtensions.GetStorageType(field.DataType);
            if (!(dataType is NestedType type)) return null;

            int childrenCount = type.Fields.Count;
            var children = new ArrayData[childrenCount];
            for (int index = 0; index < childrenCount; index++)
            {
                recordBatchEnumerator.MoveNextNode();
                Flatbuf.FieldNode childFieldNode = recordBatchEnumerator.CurrentNode;

                Field childField = type.Fields[index];
                try
                {
                    children[index] = LoadField(version, ref recordBatchEnumerator, childField, in childFieldNode, bodyData, bufferCreator);
                }
                catch
                {
                    // LoadField releases what it built for the failing child; release its siblings.
                    ReleasePartiallyRead(children);
                    throw;
                }
            }
            return children;
        }

        /// <summary>
        /// Releases fields, or children of a field, whose batch could not be read.
        /// </summary>
        private static void ReleasePartiallyRead(ArrayData[] arrays)
        {
            if (arrays != null)
            {
                foreach (ArrayData array in arrays)
                {
                    array?.Dispose();
                }
            }
        }

        private ArrowBuffer BuildArrowBuffer(ByteBuffer bodyData, Flatbuf.Buffer buffer, IBufferCreator bufferCreator)
        {
            if (buffer.Length <= 0)
            {
                return ArrowBuffer.Empty;
            }

            if (buffer.Offset < 0 || buffer.Offset > int.MaxValue ||
                buffer.Length < 0 || buffer.Length > int.MaxValue ||
                buffer.Length + buffer.Offset > bodyData.Length)
            {
                throw new InvalidDataException(
                    $"IPC buffer range is out of range for a .NET buffer: offset={buffer.Offset}, length={buffer.Length}, size={bodyData.Length}.");
            }

            int offset = (int)buffer.Offset;
            int length = (int)buffer.Length;

            var data = bodyData.ToReadOnlyMemory(offset, length);
            return bufferCreator.CreateBuffer(data);
        }
    }

    internal struct RecordBatchEnumerator
    {
        private Flatbuf.RecordBatch RecordBatch { get; }
        internal int CurrentBufferIndex { get; private set; }
        internal int CurrentNodeIndex { get; private set; }
        internal int CurrentVariadicCountIndex { get; private set; }

        internal Flatbuf.Buffer CurrentBuffer => RecordBatch.Buffers(CurrentBufferIndex).GetValueOrDefault();

        internal Flatbuf.FieldNode CurrentNode => RecordBatch.Nodes(CurrentNodeIndex).GetValueOrDefault();

        internal long CurrentVariadicCount => RecordBatch.VariadicBufferCounts(CurrentVariadicCountIndex);

        internal bool MoveNextBuffer()
        {
            return ++CurrentBufferIndex < RecordBatch.BuffersLength;
        }

        internal bool MoveNextNode()
        {
            return ++CurrentNodeIndex < RecordBatch.NodesLength;
        }

        internal bool MoveNextVariadicCount()
        {
            return ++CurrentVariadicCountIndex < RecordBatch.VariadicBufferCountsLength;
        }

        internal RecordBatchEnumerator(in Flatbuf.RecordBatch recordBatch)
        {
            RecordBatch = recordBatch;
            CurrentBufferIndex = 0;
            CurrentNodeIndex = 0;
            CurrentVariadicCountIndex = 0;
        }
    }
}
