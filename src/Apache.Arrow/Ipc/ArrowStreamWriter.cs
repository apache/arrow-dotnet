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
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow.Arrays;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using Google.FlatBuffers;

namespace Apache.Arrow.Ipc
{
    public class ArrowStreamWriter : IDisposable
    {
        private class ArrowRecordBatchFlatBufferBuilder :
            IArrowArrayVisitor<Int8Array>,
            IArrowArrayVisitor<Int16Array>,
            IArrowArrayVisitor<Int32Array>,
            IArrowArrayVisitor<Int64Array>,
            IArrowArrayVisitor<UInt8Array>,
            IArrowArrayVisitor<UInt16Array>,
            IArrowArrayVisitor<UInt32Array>,
            IArrowArrayVisitor<UInt64Array>,
#if NET5_0_OR_GREATER
            IArrowArrayVisitor<HalfFloatArray>,
#endif
            IArrowArrayVisitor<FloatArray>,
            IArrowArrayVisitor<DoubleArray>,
            IArrowArrayVisitor<BooleanArray>,
            IArrowArrayVisitor<TimestampArray>,
            IArrowArrayVisitor<Date32Array>,
            IArrowArrayVisitor<Date64Array>,
            IArrowArrayVisitor<Time32Array>,
            IArrowArrayVisitor<Time64Array>,
            IArrowArrayVisitor<DurationArray>,
            IArrowArrayVisitor<YearMonthIntervalArray>,
            IArrowArrayVisitor<DayTimeIntervalArray>,
            IArrowArrayVisitor<MonthDayNanosecondIntervalArray>,
            IArrowArrayVisitor<ListArray>,
            IArrowArrayVisitor<ListViewArray>,
            IArrowArrayVisitor<LargeListArray>,
            IArrowArrayVisitor<LargeListViewArray>,
            IArrowArrayVisitor<FixedSizeListArray>,
            IArrowArrayVisitor<StringArray>,
            IArrowArrayVisitor<StringViewArray>,
            IArrowArrayVisitor<LargeStringArray>,
            IArrowArrayVisitor<BinaryArray>,
            IArrowArrayVisitor<BinaryViewArray>,
            IArrowArrayVisitor<LargeBinaryArray>,
            IArrowArrayVisitor<FixedSizeBinaryArray>,
            IArrowArrayVisitor<StructArray>,
            IArrowArrayVisitor<UnionArray>,
            IArrowArrayVisitor<Decimal32Array>,
            IArrowArrayVisitor<Decimal64Array>,
            IArrowArrayVisitor<Decimal128Array>,
            IArrowArrayVisitor<Decimal256Array>,
            IArrowArrayVisitor<DictionaryArray>,
            IArrowArrayVisitor<RunEndEncodedArray>,
            IArrowArrayVisitor<NullArray>,
            IDisposable
        {
            public readonly struct FieldNode
            {
                public readonly int Length;
                public readonly int NullCount;

                public FieldNode(int length, int nullCount)
                {
                    Length = length;
                    NullCount = nullCount;
                }
            }

            public readonly struct Buffer : IDisposable
            {
                public readonly ReadOnlyMemory<byte> DataBuffer;
                public readonly long Offset;
                private readonly IDisposable _owner;

                public Buffer(ReadOnlyMemory<byte> buffer, long offset, IDisposable owner)
                {
                    DataBuffer = buffer;
                    Offset = offset;
                    _owner = owner;
                }
                public void Dispose() => _owner?.Dispose();

                internal Buffer WithoutOwner() => new Buffer(DataBuffer, Offset, null);
            }

            private readonly List<FieldNode> _fieldNodes;
            private readonly List<Buffer> _buffers;
            private readonly ICompressionCodec _compressionCodec;
            private readonly MemoryAllocator _allocator;
            private readonly MemoryStream _fallbackCompressionStream;
            // Holds visitor-owned arrays (e.g., normalized REE slices) whose buffers are
            // referenced by entries in _buffers. They must outlive WriteBufferData and be
            // disposed afterwards.
            private List<IDisposable> _deferredDisposals;
            public IReadOnlyList<FieldNode> FieldNodes => _fieldNodes;
            public IReadOnlyList<Buffer> Buffers => _buffers;

            public List<long> VariadicCounts { get; private set; }
            public long TotalLength { get; private set; }

            public ArrowRecordBatchFlatBufferBuilder(
                ICompressionCodec compressionCodec, MemoryAllocator allocator, MemoryStream fallbackCompressionStream)
            {
                _compressionCodec = compressionCodec;
                _allocator = allocator;
                _fallbackCompressionStream = fallbackCompressionStream;
                _fieldNodes = new List<FieldNode>();
                _buffers = new List<Buffer>();
                TotalLength = 0;
            }

            /// <summary>
            /// Releases the buffer at <paramref name="index"/> once it has been written, so that
            /// temporary buffers are freed as early as possible.
            /// </summary>
            public void ReleaseBuffer(int index)
            {
                Buffer buffer = _buffers[index];
                _buffers[index] = buffer.WithoutOwner();
                buffer.Dispose();
            }

            /// <summary>
            /// Releases every buffer not yet released, along with arrays whose buffers they refer
            /// to. Writing releases buffers as it goes; this also covers a write that fails partway
            /// through, which would otherwise leave the rest to be reclaimed only by finalization,
            /// if at all.
            /// </summary>
            public void Dispose()
            {
                for (int i = 0; i < _buffers.Count; i++)
                {
                    ReleaseBuffer(i);
                }

                if (_deferredDisposals == null)
                {
                    return;
                }

                foreach (IDisposable disposable in _deferredDisposals)
                {
                    disposable.Dispose();
                }
                _deferredDisposals.Clear();
            }

            private void DeferDisposal(IDisposable disposable)
            {
                _deferredDisposals ??= new List<IDisposable>();
                _deferredDisposals.Add(disposable);
            }

            public void VisitArray(IArrowArray array)
            {
                _fieldNodes.Add(new FieldNode(array.Length, array.NullCount));

                array.Accept(this);
            }

            public void Visit(Int8Array array) => VisitPrimitiveArray(array);
            public void Visit(Int16Array array) => VisitPrimitiveArray(array);
            public void Visit(Int32Array array) => VisitPrimitiveArray(array);
            public void Visit(Int64Array array) => VisitPrimitiveArray(array);
            public void Visit(UInt8Array array) => VisitPrimitiveArray(array);
            public void Visit(UInt16Array array) => VisitPrimitiveArray(array);
            public void Visit(UInt32Array array) => VisitPrimitiveArray(array);
            public void Visit(UInt64Array array) => VisitPrimitiveArray(array);
#if NET5_0_OR_GREATER
            public void Visit(HalfFloatArray array) => VisitPrimitiveArray(array);
#endif
            public void Visit(FloatArray array) => VisitPrimitiveArray(array);
            public void Visit(DoubleArray array) => VisitPrimitiveArray(array);
            public void Visit(TimestampArray array) => VisitPrimitiveArray(array);
            public void Visit(Date32Array array) => VisitPrimitiveArray(array);
            public void Visit(Date64Array array) => VisitPrimitiveArray(array);
            public void Visit(Time32Array array) => VisitPrimitiveArray(array);
            public void Visit(Time64Array array) => VisitPrimitiveArray(array);
            public void Visit(DurationArray array) => VisitPrimitiveArray(array);
            public void Visit(YearMonthIntervalArray array) => VisitPrimitiveArray(array);
            public void Visit(DayTimeIntervalArray array) => VisitPrimitiveArray(array);
            public void Visit(MonthDayNanosecondIntervalArray array) => VisitPrimitiveArray(array);

            private void VisitPrimitiveArray<T>(PrimitiveArray<T> array)
                where T : struct, IEquatable<T>
            {
                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));
                _buffers.Add(CreateSlicedBuffer<T>(array.ValueBuffer, array.Offset, array.Length, false));
            }

            public void Visit(BooleanArray array)
            {
                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));
                _buffers.Add(CreateBitmapBuffer(array.ValueBuffer, array.Offset, array.Length, false));
            }

            public void Visit(ListArray array)
            {
                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));
                _buffers.Add(CreateBuffer(GetZeroBasedValueOffsets(array.ValueOffsetsBuffer, array.Offset, array.Length), true));

                int valuesOffset = 0;
                int valuesLength = 0;
                if (array.Length > 0)
                {
                    valuesOffset = array.ValueOffsets[0];
                    valuesLength = array.ValueOffsets[array.Length] - valuesOffset;
                }

                var values = array.Values;
                if (valuesOffset > 0 || valuesLength < values.Length)
                {
                    values = ArrowArrayFactory.Slice(values, valuesOffset, valuesLength);
                }

                VisitArray(values);
            }

            public void Visit(ListViewArray array)
            {
                var (valueOffsetsBuffer, minOffset, maxEnd) = GetZeroBasedListViewOffsets(array);

                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));
                _buffers.Add(CreateBuffer(valueOffsetsBuffer, true));
                _buffers.Add(CreateSlicedBuffer<int>(array.SizesBuffer, array.Offset, array.Length, false));

                IArrowArray values = array.Values;
                if (minOffset != 0 || values.Length != maxEnd)
                {
                    values = ArrowArrayFactory.Slice(values, minOffset, maxEnd - minOffset);
                }

                VisitArray(values);
            }

            public void Visit(LargeListArray array)
            {
                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));
                _buffers.Add(CreateBuffer(GetZeroBasedLongValueOffsets(array.ValueOffsetsBuffer, array.Offset, array.Length), true));

                int valuesOffset = 0;
                int valuesLength = 0;
                if (array.Length > 0)
                {
                    valuesOffset = checked((int)array.ValueOffsets[0]);
                    valuesLength = checked((int)array.ValueOffsets[array.Length] - valuesOffset);
                }

                var values = array.Values;
                if (valuesOffset > 0 || valuesLength < values.Length)
                {
                    values = ArrowArrayFactory.Slice(values, valuesOffset, valuesLength);
                }

                VisitArray(values);
            }

            public void Visit(LargeListViewArray array)
            {
                var (valueOffsetsBuffer, minOffset, maxEnd) = GetZeroBasedLargeListViewOffsets(array);

                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));
                _buffers.Add(CreateBuffer(valueOffsetsBuffer, true));
                _buffers.Add(CreateSlicedBuffer<long>(array.SizesBuffer, array.Offset, array.Length, false));

                IArrowArray values = array.Values;
                if (minOffset != 0 || values.Length != maxEnd)
                {
                    values = ArrowArrayFactory.Slice(values, checked((int)minOffset), checked((int)(maxEnd - minOffset)));
                }

                VisitArray(values);
            }

            public void Visit(FixedSizeListArray array)
            {
                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));

                var listSize = ((FixedSizeListType)array.Data.DataType).ListSize;
                var valuesSlice =
                    ArrowArrayFactory.Slice(array.Values, array.Offset * listSize, array.Length * listSize);

                VisitArray(valuesSlice);
            }

            public void Visit(StringArray array) => Visit(array as BinaryArray);

            public void Visit(StringViewArray array) => Visit(array as BinaryViewArray);

            public void Visit(LargeStringArray array) => Visit(array as LargeBinaryArray);

            public void Visit(BinaryArray array)
            {
                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));
                _buffers.Add(CreateBuffer(GetZeroBasedValueOffsets(array.ValueOffsetsBuffer, array.Offset, array.Length), true));

                int valuesOffset = 0;
                int valuesLength = 0;
                if (array.Length > 0)
                {
                    valuesOffset = array.ValueOffsets[0];
                    valuesLength = array.ValueOffsets[array.Length] - valuesOffset;
                }

                _buffers.Add(CreateSlicedBuffer<byte>(array.ValueBuffer, valuesOffset, valuesLength, false));
            }

            public void Visit(BinaryViewArray array)
            {
                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));
                _buffers.Add(CreateSlicedBuffer<Scalars.BinaryView>(array.ViewsBuffer, array.Offset, array.Length, false));
                for (int i = 0; i < array.DataBufferCount; i++)
                {
                    _buffers.Add(CreateBuffer(array.DataBuffer(i), false));
                }
                VariadicCounts = VariadicCounts ?? new List<long>();
                VariadicCounts.Add(array.DataBufferCount);
            }

            public void Visit(LargeBinaryArray array)
            {
                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));
                _buffers.Add(CreateBuffer(GetZeroBasedLongValueOffsets(array.ValueOffsetsBuffer, array.Offset, array.Length), true));

                int valuesOffset = 0;
                int valuesLength = 0;
                if (array.Length > 0)
                {
                    valuesOffset = checked((int)array.ValueOffsets[0]);
                    valuesLength = checked((int)array.ValueOffsets[array.Length]) - valuesOffset;
                }

                _buffers.Add(CreateSlicedBuffer<byte>(array.ValueBuffer, valuesOffset, valuesLength, false));
            }

            public void Visit(FixedSizeBinaryArray array)
            {
                var itemSize = ((FixedSizeBinaryType)array.Data.DataType).ByteWidth;
                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));
                _buffers.Add(CreateSlicedBuffer(array.ValueBuffer, itemSize, array.Offset, array.Length, false));
            }

            public void Visit(Decimal32Array array) => Visit(array as FixedSizeBinaryArray);

            public void Visit(Decimal64Array array) => Visit(array as FixedSizeBinaryArray);

            public void Visit(Decimal128Array array) => Visit(array as FixedSizeBinaryArray);

            public void Visit(Decimal256Array array) => Visit(array as FixedSizeBinaryArray);

            public void Visit(StructArray array)
            {
                _buffers.Add(CreateBitmapBuffer(array.NullBitmapBuffer, array.Offset, array.Length, false));

                for (int i = 0; i < array.Fields.Count; i++)
                {
                    // Fields property accessor handles slicing field arrays if required
                    VisitArray(array.Fields[i]);
                }
            }

            public void Visit(UnionArray array)
            {
                _buffers.Add(CreateSlicedBuffer<byte>(array.TypeBuffer, array.Offset, array.Length, false));

                ArrowBuffer? offsets = (array as DenseUnionArray)?.ValueOffsetBuffer;
                if (offsets != null)
                {
                    _buffers.Add(CreateSlicedBuffer<int>(offsets.Value, array.Offset, array.Length, false));
                }

                for (int i = 0; i < array.Fields.Count; i++)
                {
                    // Fields property accessor handles slicing field arrays for sparse union arrays if required
                    VisitArray(array.Fields[i]);
                }
            }

            public void Visit(DictionaryArray array)
            {
                // Dictionary is serialized separately in Dictionary serialization.
                // We are only interested in indices at this context.

                array.Indices.Accept(this);
            }

            public void Visit(RunEndEncodedArray array)
            {
                // REE arrays have no buffers at the top level, only child arrays.
                // The IPC stream format always encodes arrays with offset=0, so a sliced REE
                // must be normalized to the slice range before writing — otherwise the
                // deserialized array's logical position 0 would map to the underlying array's
                // physical run 0 instead of the slice's start.
                //
                // Normalize() returns an independently-owned array (via SliceShared on the
                // values child). The visitor records ReadOnlyMemory<byte> references to those
                // buffers in _buffers, so the normalized array must remain alive until after
                // WriteBufferData runs. Defer disposal until then.
                RunEndEncodedArray normalized = array.Normalize();
                DeferDisposal(normalized);
                VisitArray(normalized.RunEnds);
                VisitArray(normalized.Values);
            }

            public void Visit(NullArray array)
            {
                // There are no buffers for a NullArray
            }

            private ArrowBuffer GetZeroBasedValueOffsets(ArrowBuffer valueOffsetsBuffer, int arrayOffset, int arrayLength)
            {
                var requiredBytes = CalculatePaddedBufferLength(sizeof(int) * (arrayLength + 1));

                if (arrayOffset != 0)
                {
                    // Array has been sliced, so we need to shift and adjust the offsets
                    var originalOffsets = valueOffsetsBuffer.Span.CastTo<int>().Slice(arrayOffset, arrayLength + 1);
                    int firstOffset = arrayLength > 0 ? originalOffsets[0] : 0;

                    var newValueOffsetsBuffer = _allocator.Allocate(requiredBytes);
                    var newValueOffsets = newValueOffsetsBuffer.Memory.Span.CastTo<int>();

                    for (int i = 0; i < arrayLength + 1; ++i)
                    {
                        newValueOffsets[i] = originalOffsets[i] - firstOffset;
                    }

                    return new ArrowBuffer(newValueOffsetsBuffer, _allocator.Lifetime);
                }
                else if (valueOffsetsBuffer.Length > requiredBytes)
                {
                    // Array may have been sliced but the offset is zero,
                    // so we can truncate the existing offsets
                    return new ArrowBuffer(valueOffsetsBuffer.Memory.Slice(0, requiredBytes));
                }
                else
                {
                    // Use the full buffer, but create a copy that is externally owned
                    return new ArrowBuffer(valueOffsetsBuffer.Memory);
                }
            }

            private ArrowBuffer GetZeroBasedLongValueOffsets(ArrowBuffer valueOffsetsBuffer, int arrayOffset, int arrayLength)
            {
                var requiredBytes = CalculatePaddedBufferLength(checked(sizeof(long) * (arrayLength + 1)));

                if (arrayOffset != 0)
                {
                    // Array has been sliced, so we need to shift and adjust the offsets
                    var originalOffsets = valueOffsetsBuffer.Span.CastTo<long>().Slice(arrayOffset, arrayLength + 1);
                    var firstOffset = arrayLength > 0 ? originalOffsets[0] : 0L;

                    var newValueOffsetsBuffer = _allocator.Allocate(requiredBytes);
                    var newValueOffsets = newValueOffsetsBuffer.Memory.Span.CastTo<long>();

                    for (int i = 0; i < arrayLength + 1; ++i)
                    {
                        newValueOffsets[i] = originalOffsets[i] - firstOffset;
                    }
                    return new ArrowBuffer(newValueOffsetsBuffer, _allocator.Lifetime);
                }
                else if (valueOffsetsBuffer.Length > requiredBytes)
                {
                    // Array may have been sliced but the offset is zero,
                    // so we can truncate the existing offsets
                    return new ArrowBuffer(valueOffsetsBuffer.Memory.Slice(0, requiredBytes));
                }
                else
                {
                    // Use the full buffer, create new buffer that is externally owned
                    return new ArrowBuffer(valueOffsetsBuffer.Memory);
                }
            }

            private (ArrowBuffer Buffer, int minOffset, int maxEnd) GetZeroBasedListViewOffsets(ListViewArray array)
            {
                if (array.Length == 0)
                {
                    return (ArrowBuffer.Empty, 0, 0);
                }

                var offsets = array.ValueOffsets;
                var sizes = array.Sizes;

                int minOffset = offsets[0];
                int maxEnd = offsets[array.Length - 1] + sizes[array.Length - 1];

                // Min possible offset is zero, and max possible end is the values length.
                // If these match the first offset and last end we don't need to do anything further,
                // but otherwise we need to iterate over each index in case the offsets aren't ordered.
                if (minOffset != 0 || maxEnd != array.Values.Length)
                {
                    for (int i = 0; i < array.Length; ++i)
                    {
                        minOffset = Math.Min(minOffset, offsets[i]);
                        maxEnd = Math.Max(maxEnd, offsets[i] + sizes[i]);
                    }
                }

                var requiredBytes = CalculatePaddedBufferLength(sizeof(int) * array.Length);

                if (minOffset == 0)
                {
                    // No need to adjust the offsets, but we may need to slice the offsets buffer.
                    ArrowBuffer buffer;
                    if (array.Offset != 0 || array.ValueOffsetsBuffer.Length > requiredBytes)
                    {
                        var byteOffset = sizeof(int) * array.Offset;
                        var sliceLength = Math.Min(requiredBytes, array.ValueOffsetsBuffer.Length - byteOffset);
                        buffer = new ArrowBuffer(array.ValueOffsetsBuffer.Memory.Slice(byteOffset, sliceLength));
                    }
                    else
                    {
                        // create a copy that's externally owned
                        buffer = new ArrowBuffer(array.ValueOffsetsBuffer.Memory);
                    }

                    return (buffer, minOffset, maxEnd);
                }

                // Compute shifted offsets
                var newOffsetsBuffer = _allocator.Allocate(requiredBytes);
                var newOffsets = newOffsetsBuffer.Memory.Span.CastTo<int>();
                for (int i = 0; i < array.Length; ++i)
                {
                    newOffsets[i] = offsets[i] - minOffset;
                }

                return (new ArrowBuffer(newOffsetsBuffer, _allocator.Lifetime), minOffset, maxEnd);
            }

            private (ArrowBuffer Buffer, long minOffset, long maxEnd) GetZeroBasedLargeListViewOffsets(LargeListViewArray array)
            {
                if (array.Length == 0)
                {
                    return (ArrowBuffer.Empty, 0, 0);
                }

                var offsets = array.ValueOffsets;
                var sizes = array.Sizes;

                long minOffset = offsets[0];
                long maxEnd = offsets[array.Length - 1] + sizes[array.Length - 1];

                if (minOffset != 0 || maxEnd != array.Values.Length)
                {
                    for (int i = 0; i < array.Length; ++i)
                    {
                        minOffset = Math.Min(minOffset, offsets[i]);
                        maxEnd = Math.Max(maxEnd, offsets[i] + sizes[i]);
                    }
                }

                var requiredBytes = CalculatePaddedBufferLength(sizeof(long) * array.Length);

                if (minOffset == 0)
                {
                    ArrowBuffer buffer;
                    if (array.Offset != 0 || array.ValueOffsetsBuffer.Length > requiredBytes)
                    {
                        var byteOffset = sizeof(long) * array.Offset;
                        var sliceLength = Math.Min(requiredBytes, array.ValueOffsetsBuffer.Length - byteOffset);
                        buffer = new ArrowBuffer(array.ValueOffsetsBuffer.Memory.Slice(byteOffset, sliceLength));
                    }
                    else
                    {
                        buffer = new ArrowBuffer(array.ValueOffsetsBuffer.Memory);
                    }

                    return (buffer, minOffset, maxEnd);
                }

                var newOffsetsBuffer = _allocator.Allocate(requiredBytes);
                var newOffsets = newOffsetsBuffer.Memory.Span.CastTo<long>();
                for (int i = 0; i < array.Length; ++i)
                {
                    newOffsets[i] = offsets[i] - minOffset;
                }

                return (new ArrowBuffer(newOffsetsBuffer, _allocator.Lifetime), minOffset, maxEnd);
            }

            private Buffer CreateBitmapBuffer(ArrowBuffer buffer, int offset, int length, bool locallyOwned)
            {
                if (buffer.IsEmpty)
                {
                    return CreateBuffer(buffer, locallyOwned);
                }

                var paddedLength = CalculatePaddedBufferLength(BitUtility.ByteCount(length));
                if (offset % 8 == 0)
                {
                    var byteOffset = offset / 8;
                    var sliceLength = Math.Min(paddedLength, buffer.Length - byteOffset);

                    return CreateBuffer(buffer.Memory.Slice(byteOffset, sliceLength), locallyOwned ? buffer : null);
                }
                else
                {
                    // Need to copy bitmap so the first bit is aligned with the first byte
                    var memoryOwner = _allocator.Allocate(paddedLength);
                    var outputSpan = memoryOwner.Memory.Span;
                    var inputSpan = buffer.Span;
                    for (var i = 0; i < length; ++i)
                    {
                        BitUtility.SetBit(outputSpan, i, BitUtility.GetBit(inputSpan, offset + i));
                    }

                    return CreateBuffer(memoryOwner);
                }
            }

            private Buffer CreateSlicedBuffer<T>(ArrowBuffer buffer, int offset, int length, bool owned)
                where T : struct
            {
                return CreateSlicedBuffer(buffer, Unsafe.SizeOf<T>(), offset, length, owned);
            }

            private Buffer CreateSlicedBuffer(ArrowBuffer buffer, int itemSize, int offset, int length, bool owned)
            {
                long byteLength = (long)length * itemSize;
                long paddedLength = BitUtility.RoundUpToMultiplePowerOfTwo(byteLength, MemoryAllocator.DefaultAlignment);
                if (offset != 0 || paddedLength < buffer.Length)
                {
                    int byteOffset = checked(offset * itemSize);
                    int sliceLength = (int)Math.Min(paddedLength, buffer.Length - byteOffset);
                    return CreateBuffer(buffer.Memory.Slice(byteOffset, sliceLength),
                        owned ? buffer : null);
                }

                return CreateBuffer(buffer, owned);
            }

            private Buffer CreateBuffer(ArrowBuffer buffer, bool locallyOwned)
            {
                if (locallyOwned)
                {
                    // this buffer is locally owned, we can dispose it
                    return CreateBuffer(buffer.Memory, buffer);
                }
                return CreateBuffer(buffer.Memory, null);
            }

            private Buffer CreateBuffer(IMemoryOwner<byte> bufferOwner)
            {
                return CreateBuffer(bufferOwner.Memory, bufferOwner);
            }

            private Buffer CreateBuffer(ReadOnlyMemory<byte> buffer, IDisposable localBufferOwner)
            {
                long offset = TotalLength;
                const int UncompressedLengthSize = 8;

                ReadOnlyMemory<byte> bufferToWrite;
                IMemoryOwner<byte> bufferOwner = null;
                if (_compressionCodec == null)
                {
                    bufferToWrite = buffer;
                }
                else if (buffer.Length == 0)
                {
                    // Write zero length and skip compression
                    bufferOwner = _allocator.Allocate(UncompressedLengthSize);
                    BinaryPrimitives.WriteInt64LittleEndian(bufferOwner.Memory.Span, 0);
                    bufferToWrite = bufferOwner.Memory.Slice(0, UncompressedLengthSize);
                    // the local source buffer owner can be disposed, its memory is no longer needed
                    localBufferOwner?.Dispose();
                }
                else
                {
                    try
                    {
                        // See format/Message.fbs, and the BUFFER BodyCompressionMethod for documentation on how
                        // compressed buffers are stored.
                        int newBufferLength = checked(UncompressedLengthSize + buffer.Length);
                        bufferOwner = _allocator.Allocate(newBufferLength);

                        if (TryCompress(buffer, bufferOwner.Memory.Slice(UncompressedLengthSize, buffer.Length), out int bytesWritten))
                        {
                            // Write the uncompressed length to the start of the buffer
                            BinaryPrimitives.WriteInt64LittleEndian(bufferOwner.Memory.Span, buffer.Length);
                            bufferToWrite = bufferOwner.Memory.Slice(0, bytesWritten + UncompressedLengthSize);
                        }
                        else
                        {
                            // TryCompress failed, because the buffer is too small.
                            // If the compressed buffer is larger than the uncompressed buffer, use the uncompressed
                            // buffer instead, and indicate this by setting the uncompressed length to -1
                            BinaryPrimitives.WriteInt64LittleEndian(bufferOwner.Memory.Span, -1);
                            buffer.CopyTo(bufferOwner.Memory.Slice(UncompressedLengthSize));
                            bufferToWrite = bufferOwner.Memory.Slice(0, newBufferLength);
                        }
                    }
                    catch
                    {
                        // Nothing has taken either buffer yet
                        bufferOwner?.Dispose();
                        localBufferOwner?.Dispose();
                        throw;
                    }
                    // the local source buffer owner can be disposed, its memory was copied
                    localBufferOwner?.Dispose();
                }

                long paddedLength = BitUtility.RoundUpToMultipleOf8(bufferToWrite.Length);
                TotalLength += paddedLength;
                // if the buffer is owned locally or allocated in the method, we can dispose it after writing the buffer to the stream
                return new Buffer(bufferToWrite, offset, (IDisposable)bufferOwner ?? localBufferOwner);
            }

            private bool TryCompress(ReadOnlyMemory<byte> source, Memory<byte> destination, out int bytesWritten)
            {
                if (_compressionCodec is ITryCompressionCodec tryCompressionCodec)
                    return tryCompressionCodec.TryCompress(source, destination, out bytesWritten);
                // Fallback to using a memory stream for compression
                _fallbackCompressionStream.Seek(0, SeekOrigin.Begin);
                _fallbackCompressionStream.SetLength(0);
                _compressionCodec.Compress(source, _fallbackCompressionStream);
                if (_fallbackCompressionStream.Length >= destination.Length)
                {
                    bytesWritten = 0;
                    return false;
                }
                _fallbackCompressionStream.Seek(0, SeekOrigin.Begin);
                bytesWritten = _fallbackCompressionStream.ReadFullBuffer(destination);
                return true;
            }

            public void Visit(IArrowArray array)
            {
                throw new NotImplementedException();
            }
        }

        protected Stream BaseStream { get; }

        private protected FlatBufferBuilder Builder { get; }

        protected bool HasWrittenSchema { get; set; }

        private protected bool HasWrittenDictionaryBatch { get; set; }

        private bool HasWrittenStart { get; set; }

        private bool HasWrittenEnd { get; set; }

        protected Schema Schema { get; }

        private readonly bool _leaveOpen;
        private readonly IpcOptions _options;
        private readonly MemoryAllocator _allocator;
        // Fallback for compression codec, not implementing TryCompress.
        // Reuse a single memory stream for writing compressed
        private readonly MemoryStream _fallbackCompressionStream = new MemoryStream();

        private protected const Flatbuf.MetadataVersion CurrentMetadataVersion = Flatbuf.MetadataVersion.V5;

        private static readonly byte[] s_padding = new byte[64];

        private readonly ArrowTypeFlatbufferBuilder _fieldTypeBuilder;

        private DictionaryMemo _dictionaryMemo;
        private DictionaryMemo DictionaryMemo => _dictionaryMemo ??= new DictionaryMemo();

        public ArrowStreamWriter(Stream baseStream, Schema schema)
            : this(baseStream, schema, leaveOpen: false)
        {
        }

        public ArrowStreamWriter(Stream baseStream, Schema schema, bool leaveOpen)
            : this(baseStream, schema, leaveOpen, options: null, allocator: null)
        {
        }

        public ArrowStreamWriter(Stream baseStream, Schema schema, bool leaveOpen, IpcOptions options)
            : this(baseStream, schema, leaveOpen, options, allocator: null)
        {
        }

        public ArrowStreamWriter(Stream baseStream, Schema schema, bool leaveOpen, IpcOptions options, MemoryAllocator allocator)
        {
            BaseStream = baseStream ?? throw new ArgumentNullException(nameof(baseStream));
            Schema = schema ?? throw new ArgumentNullException(nameof(schema));
            _leaveOpen = leaveOpen;
            _allocator = allocator ?? MemoryAllocator.Default.Value;

            Builder = new FlatBufferBuilder(1024);
            HasWrittenSchema = false;

            _fieldTypeBuilder = new ArrowTypeFlatbufferBuilder(Builder);
            _options = options ?? IpcOptions.Default;

            if (_options.CompressionCodec.HasValue && _options.CompressionCodecFactory == null)
            {
                throw new ArgumentException(
                    $"A {nameof(_options.CompressionCodecFactory)} must be provided when a {nameof(_options.CompressionCodec)} is specified",
                    nameof(options));
            }
        }

        private Offset<Flatbuf.BodyCompression> GetBodyCompression()
        {
            if (_options.CompressionCodec == null)
            {
                return default;
            }

            var compressionType = _options.CompressionCodec.Value switch
            {
                CompressionCodecType.Lz4Frame => Flatbuf.CompressionType.LZ4_FRAME,
                CompressionCodecType.Zstd => Flatbuf.CompressionType.ZSTD,
                _ => throw new ArgumentOutOfRangeException()
            };
            return Flatbuf.BodyCompression.CreateBodyCompression(
                Builder, compressionType, Flatbuf.BodyCompressionMethod.BUFFER);
        }

        private protected void WriteRecordBatchInternal(RecordBatch recordBatch, IReadOnlyDictionary<string, string> customMetadata)
        {
            // TODO: Truncate buffers with extraneous padding / unused capacity
            // TODO: Compare record batch schema

            ValidateCustomMetadata(customMetadata);

            // Derived writers use WriteStartInternal to emit a preamble before any message
            // (ArrowFileWriter writes the file magic there). Doing this here rather than in
            // the public entry points means a new WriteRecordBatch overload cannot skip it.
            WriteStart();

            if (!HasWrittenSchema)
            {
                WriteSchema(Schema);
                HasWrittenSchema = true;
            }

            if (!HasWrittenDictionaryBatch)
            {
                DictionaryCollector.Collect(Schema, recordBatch, ref _dictionaryMemo);
                WriteDictionaries(_dictionaryMemo);
                HasWrittenDictionaryBatch = true;
            }

            (ArrowRecordBatchFlatBufferBuilder recordBatchBuilder, VectorOffset fieldNodesVectorOffset, VectorOffset variadicCountsOffset) =
                PrepareWritingRecordBatch(recordBatch);

            using var builder = recordBatchBuilder;

            VectorOffset buffersVectorOffset = Builder.EndVector();

            VectorOffset customMetadataVectorOffset = GetCustomMetadataOffset(customMetadata);

            // Serialize record batch

            StartingWritingRecordBatch();

            Offset<Flatbuf.RecordBatch> recordBatchOffset = Flatbuf.RecordBatch.CreateRecordBatch(Builder, recordBatch.Length,
                fieldNodesVectorOffset,
                buffersVectorOffset,
                GetBodyCompression(),
                variadicCountsOffset);

            long metadataLength = WriteMessage(Flatbuf.MessageHeader.RecordBatch,
                recordBatchOffset, recordBatchBuilder.TotalLength, customMetadataVectorOffset);

            long bufferLength = WriteBufferData(recordBatchBuilder);

            FinishedWritingRecordBatch(bufferLength, metadataLength);
        }

        private protected async Task WriteRecordBatchInternalAsync(RecordBatch recordBatch,
            IReadOnlyDictionary<string, string> customMetadata,
            CancellationToken cancellationToken = default)
        {
            // TODO: Compare record batch schema

            ValidateCustomMetadata(customMetadata);

            // See the comment in WriteRecordBatchInternal.
            await WriteStartAsync(cancellationToken).ConfigureAwait(false);

            if (!HasWrittenSchema)
            {
                await WriteSchemaAsync(Schema, cancellationToken).ConfigureAwait(false);
                HasWrittenSchema = true;
            }

            if (!HasWrittenDictionaryBatch)
            {
                DictionaryCollector.Collect(Schema, recordBatch, ref _dictionaryMemo);
                await WriteDictionariesAsync(_dictionaryMemo, cancellationToken).ConfigureAwait(false);
                HasWrittenDictionaryBatch = true;
            }

            (ArrowRecordBatchFlatBufferBuilder recordBatchBuilder, VectorOffset fieldNodesVectorOffset, VectorOffset variadicCountsOffset) =
                PrepareWritingRecordBatch(recordBatch);

            using var builder = recordBatchBuilder;

            VectorOffset buffersVectorOffset = Builder.EndVector();

            VectorOffset customMetadataVectorOffset = GetCustomMetadataOffset(customMetadata);

            // Serialize record batch

            StartingWritingRecordBatch();

            Offset<Flatbuf.RecordBatch> recordBatchOffset = Flatbuf.RecordBatch.CreateRecordBatch(Builder, recordBatch.Length,
                fieldNodesVectorOffset,
                buffersVectorOffset,
                GetBodyCompression(),
                variadicCountsOffset);

            long metadataLength = await WriteMessageAsync(Flatbuf.MessageHeader.RecordBatch,
                recordBatchOffset, recordBatchBuilder.TotalLength,
                customMetadataVectorOffset,
                cancellationToken).ConfigureAwait(false);

            long bufferLength = await WriteBufferDataAsync(recordBatchBuilder, cancellationToken).ConfigureAwait(false);

            FinishedWritingRecordBatch(bufferLength, metadataLength);
        }

        private long WriteBufferData(ArrowRecordBatchFlatBufferBuilder builder)
        {
            IReadOnlyList<ArrowRecordBatchFlatBufferBuilder.Buffer> buffers = builder.Buffers;
            long bodyLength = 0;

            for (int i = 0; i < buffers.Count; i++)
            {
                ReadOnlyMemory<byte> dataBuffer = buffers[i].DataBuffer;
                if (!dataBuffer.IsEmpty)
                {
                    BaseStream.Write(dataBuffer);
                    long paddedLength = BitUtility.RoundUpToMultipleOf8(dataBuffer.Length);
                    int padding = (int)(paddedLength - dataBuffer.Length);
                    if (padding > 0)
                    {
                        WritePadding(padding);
                    }
                    bodyLength += paddedLength;
                }

                // Release the buffer after writing. If a write throws, the builder's Dispose
                // releases the buffers not reached.
                builder.ReleaseBuffer(i);
            }

            // Write padding so the record batch message body length is a multiple of 8 bytes

            int bodyPaddingLength = CalculatePadding(bodyLength);

            WritePadding(bodyPaddingLength);

            return bodyLength + bodyPaddingLength;
        }

        private async ValueTask<long> WriteBufferDataAsync(ArrowRecordBatchFlatBufferBuilder builder, CancellationToken cancellationToken = default)
        {
            IReadOnlyList<ArrowRecordBatchFlatBufferBuilder.Buffer> buffers = builder.Buffers;
            long bodyLength = 0;

            for (int i = 0; i < buffers.Count; i++)
            {
                ReadOnlyMemory<byte> dataBuffer = buffers[i].DataBuffer;
                if (!dataBuffer.IsEmpty)
                {
                    await BaseStream.WriteAsync(dataBuffer, cancellationToken).ConfigureAwait(false);

                    long paddedLength = BitUtility.RoundUpToMultipleOf8(dataBuffer.Length);
                    int padding = (int)(paddedLength - dataBuffer.Length);
                    if (padding > 0)
                    {
                        await WritePaddingAsync(padding).ConfigureAwait(false);
                    }

                    bodyLength += paddedLength;
                }

                // Release the buffer after writing. If a write throws, the builder's Dispose
                // releases the buffers not reached.
                builder.ReleaseBuffer(i);
            }

            // Write padding so the record batch message body length is a multiple of 8 bytes

            int bodyPaddingLength = CalculatePadding(bodyLength);

            await WritePaddingAsync(bodyPaddingLength).ConfigureAwait(false);

            return bodyLength + bodyPaddingLength;
        }

        private Tuple<ArrowRecordBatchFlatBufferBuilder, VectorOffset, VectorOffset> PrepareWritingRecordBatch(RecordBatch recordBatch)
        {
            return PrepareWritingRecordBatch(recordBatch.Schema.FieldsList, recordBatch.ArrayList);
        }

        private Tuple<ArrowRecordBatchFlatBufferBuilder, VectorOffset, VectorOffset> PrepareWritingRecordBatch(IReadOnlyList<Field> fields, IReadOnlyList<IArrowArray> arrays)
        {
            Builder.Clear();

            // CompressionCodec can be disposed after all data is visited by the builder,
            // and doesn't need to be alive for the full lifetime of the ArrowRecordBatchFlatBufferBuilder
            using var compressionCodec = _options.CompressionCodec.HasValue
                ? _options.CompressionCodecFactory.CreateCodec(_options.CompressionCodec.Value, _options.CompressionLevel)
                : null;

            var recordBatchBuilder = new ArrowRecordBatchFlatBufferBuilder(compressionCodec, _allocator, _fallbackCompressionStream);
            try
            {
                return PrepareWritingRecordBatch(recordBatchBuilder, fields, arrays);
            }
            catch
            {
                // The caller only takes ownership of the builder once this returns.
                recordBatchBuilder.Dispose();
                throw;
            }
        }

        private Tuple<ArrowRecordBatchFlatBufferBuilder, VectorOffset, VectorOffset> PrepareWritingRecordBatch(
            ArrowRecordBatchFlatBufferBuilder recordBatchBuilder, IReadOnlyList<Field> fields, IReadOnlyList<IArrowArray> arrays)
        {
            // Visit all arrays recursively
            for (int i = 0; i < fields.Count; i++)
            {
                IArrowArray fieldArray = arrays[i];
                recordBatchBuilder.VisitArray(fieldArray);
            }

            // Serialize field nodes
            IReadOnlyList<ArrowRecordBatchFlatBufferBuilder.FieldNode> fieldNodes = recordBatchBuilder.FieldNodes;
            Flatbuf.RecordBatch.StartNodesVector(Builder, fieldNodes.Count);

            // flatbuffer struct vectors have to be created in reverse order
            for (int i = fieldNodes.Count - 1; i >= 0; i--)
            {
                Flatbuf.FieldNode.CreateFieldNode(Builder, fieldNodes[i].Length, fieldNodes[i].NullCount);
            }

            VectorOffset fieldNodesVectorOffset = Builder.EndVector();

            VectorOffset variadicCountOffset = default;
            if (recordBatchBuilder.VariadicCounts != null)
            {
                variadicCountOffset = Flatbuf.RecordBatch.CreateVariadicCountsVectorBlock(Builder, recordBatchBuilder.VariadicCounts.ToArray());
            }

            // Serialize buffers
            IReadOnlyList<ArrowRecordBatchFlatBufferBuilder.Buffer> buffers = recordBatchBuilder.Buffers;
            Flatbuf.RecordBatch.StartBuffersVector(Builder, buffers.Count);

            // flatbuffer struct vectors have to be created in reverse order
            for (int i = buffers.Count - 1; i >= 0; i--)
            {
                Flatbuf.Buffer.CreateBuffer(Builder,
                    buffers[i].Offset, buffers[i].DataBuffer.Length);
            }

            return Tuple.Create(recordBatchBuilder, fieldNodesVectorOffset, variadicCountOffset);
        }

        private protected virtual void StartingWritingDictionary()
        {
        }

        private protected virtual void FinishedWritingDictionary(long bodyLength, long metadataLength)
        {
        }

        private protected void WriteDictionaries(DictionaryMemo dictionaryMemo)
        {
            int fieldCount = dictionaryMemo?.DictionaryCount ?? 0;
            for (int i = 0; i < fieldCount; i++)
            {
                WriteDictionary(i, dictionaryMemo.GetDictionaryType(i), dictionaryMemo.GetDictionary(i));
            }
        }

        private protected void WriteDictionary(long id, IArrowType valueType, IArrowArray dictionary)
        {
            StartingWritingDictionary();

            (ArrowRecordBatchFlatBufferBuilder recordBatchBuilder, Offset<Flatbuf.DictionaryBatch> dictionaryBatchOffset) =
                CreateDictionaryBatchOffset(id, valueType, dictionary);

            using var builder = recordBatchBuilder;

            long metadataLength = WriteMessage(Flatbuf.MessageHeader.DictionaryBatch,
                dictionaryBatchOffset, recordBatchBuilder.TotalLength);

            long bufferLength = WriteBufferData(recordBatchBuilder);

            FinishedWritingDictionary(bufferLength, metadataLength);
        }

        private protected async Task WriteDictionariesAsync(DictionaryMemo dictionaryMemo, CancellationToken cancellationToken)
        {
            int fieldCount = dictionaryMemo?.DictionaryCount ?? 0;
            for (int i = 0; i < fieldCount; i++)
            {
                await WriteDictionaryAsync(i, dictionaryMemo.GetDictionaryType(i), dictionaryMemo.GetDictionary(i), cancellationToken).ConfigureAwait(false);
            }
        }

        private protected async Task WriteDictionaryAsync(long id, IArrowType valueType, IArrowArray dictionary, CancellationToken cancellationToken)
        {
            StartingWritingDictionary();

            (ArrowRecordBatchFlatBufferBuilder recordBatchBuilder, Offset<Flatbuf.DictionaryBatch> dictionaryBatchOffset) =
                CreateDictionaryBatchOffset(id, valueType, dictionary);

            using var builder = recordBatchBuilder;

            long metadataLength = await WriteMessageAsync(Flatbuf.MessageHeader.DictionaryBatch,
                dictionaryBatchOffset, recordBatchBuilder.TotalLength, default, cancellationToken).ConfigureAwait(false);

            long bufferLength = await WriteBufferDataAsync(recordBatchBuilder, cancellationToken).ConfigureAwait(false);

            FinishedWritingDictionary(bufferLength, metadataLength);
        }

        private Tuple<ArrowRecordBatchFlatBufferBuilder, Offset<Flatbuf.DictionaryBatch>> CreateDictionaryBatchOffset(long id, IArrowType valueType, IArrowArray dictionary)
        {
            Field dictionaryField = new Field("dummy", valueType, false);

            var fields = new Field[] { dictionaryField };

            var arrays = new List<IArrowArray> { dictionary };

            (ArrowRecordBatchFlatBufferBuilder recordBatchBuilder, VectorOffset fieldNodesVectorOffset, VectorOffset variadicCountsOffset) =
                PrepareWritingRecordBatch(fields, arrays);

            VectorOffset buffersVectorOffset = Builder.EndVector();

            // Serialize record batch
            Offset<Flatbuf.RecordBatch> recordBatchOffset = Flatbuf.RecordBatch.CreateRecordBatch(Builder, dictionary.Length,
                fieldNodesVectorOffset,
                buffersVectorOffset,
                GetBodyCompression(),
                variadicCountsOffset);

            // TODO: Support delta.
            Offset<Flatbuf.DictionaryBatch> dictionaryBatchOffset = Flatbuf.DictionaryBatch.CreateDictionaryBatch(Builder, id, recordBatchOffset, false);
            return Tuple.Create(recordBatchBuilder, dictionaryBatchOffset);
        }

        private protected virtual void WriteStartInternal()
        {
            if (!HasWrittenSchema)
            {
                WriteSchema(Schema);
                HasWrittenSchema = true;
            }
        }

        private protected async virtual ValueTask WriteStartInternalAsync(CancellationToken cancellationToken)
        {
            if (!HasWrittenSchema)
            {
                await WriteSchemaAsync(Schema, cancellationToken).ConfigureAwait(false);
                HasWrittenSchema = true;
            }
        }

        private protected virtual void WriteEndInternal()
        {
            WriteIpcMessageLength(length: 0);
        }

        private protected virtual ValueTask WriteEndInternalAsync(CancellationToken cancellationToken)
        {
            return WriteIpcMessageLengthAsync(length: 0, cancellationToken);
        }

        private protected virtual void StartingWritingRecordBatch()
        {
        }

        private protected virtual void FinishedWritingRecordBatch(long bodyLength, long metadataLength)
        {
        }

        /// <summary>
        /// Writes a record batch to the stream.
        /// </summary>
        /// <remarks>
        /// A record batch whose serialized IPC message body cannot fit in a single .NET buffer
        /// (at most <see cref="int.MaxValue"/> bytes, and slightly less depending on the reader's
        /// allocator) can be written for consumption by other Arrow implementations, but cannot
        /// be read back by <see cref="ArrowStreamReader"/> or <see cref="ArrowFileReader"/>.
        /// Split large data into smaller record batches if the output needs to be read back by
        /// this library.
        /// </remarks>
        public virtual void WriteRecordBatch(RecordBatch recordBatch)
        {
            WriteRecordBatchInternal(recordBatch, customMetadata: null);
        }

        /// <summary>
        /// Writes a record batch to the stream with custom metadata attached to its IPC message.
        /// </summary>
        /// <remarks>
        /// A record batch whose serialized IPC message body cannot fit in a single .NET buffer
        /// (at most <see cref="int.MaxValue"/> bytes, and slightly less depending on the reader's
        /// allocator) can be written for consumption by other Arrow implementations, but cannot
        /// be read back by <see cref="ArrowStreamReader"/> or <see cref="ArrowFileReader"/>.
        /// Split large data into smaller record batches if the output needs to be read back by
        /// this library.
        /// </remarks>
        public virtual void WriteRecordBatch(RecordBatch recordBatch, IReadOnlyDictionary<string, string> customMetadata)
        {
            WriteRecordBatchInternal(recordBatch, customMetadata);
        }

        /// <summary>
        /// Asynchronously writes a record batch to the stream.
        /// </summary>
        /// <remarks>
        /// A record batch whose serialized IPC message body cannot fit in a single .NET buffer
        /// (at most <see cref="int.MaxValue"/> bytes, and slightly less depending on the reader's
        /// allocator) can be written for consumption by other Arrow implementations, but cannot
        /// be read back by <see cref="ArrowStreamReader"/> or <see cref="ArrowFileReader"/>.
        /// Split large data into smaller record batches if the output needs to be read back by
        /// this library.
        /// </remarks>
        public virtual Task WriteRecordBatchAsync(RecordBatch recordBatch, CancellationToken cancellationToken = default)
        {
            return WriteRecordBatchInternalAsync(recordBatch, customMetadata: null, cancellationToken);
        }

        /// <summary>
        /// Asynchronously writes a record batch to the stream with custom metadata attached to
        /// its IPC message.
        /// </summary>
        /// <remarks>
        /// A record batch whose serialized IPC message body cannot fit in a single .NET buffer
        /// (at most <see cref="int.MaxValue"/> bytes, and slightly less depending on the reader's
        /// allocator) can be written for consumption by other Arrow implementations, but cannot
        /// be read back by <see cref="ArrowStreamReader"/> or <see cref="ArrowFileReader"/>.
        /// Split large data into smaller record batches if the output needs to be read back by
        /// this library.
        /// </remarks>
        public virtual Task WriteRecordBatchAsync(RecordBatch recordBatch, IReadOnlyDictionary<string, string> customMetadata, CancellationToken cancellationToken = default)
        {
            return WriteRecordBatchInternalAsync(recordBatch, customMetadata, cancellationToken);
        }

        public void WriteStart()
        {
            if (!HasWrittenStart)
            {
                WriteStartInternal();
                HasWrittenStart = true;
            }
        }

        public async Task WriteStartAsync(CancellationToken cancellationToken = default)
        {
            if (!HasWrittenStart)
            {
                await WriteStartInternalAsync(cancellationToken);
                HasWrittenStart = true;
            }
        }

        public void WriteEnd()
        {
            if (!HasWrittenEnd)
            {
                WriteEndInternal();
                HasWrittenEnd = true;
            }
        }

        public async Task WriteEndAsync(CancellationToken cancellationToken = default)
        {
            if (!HasWrittenEnd)
            {
                await WriteEndInternalAsync(cancellationToken);
                HasWrittenEnd = true;
            }
        }

        private protected Offset<Flatbuf.Schema> SerializeSchema(Schema schema)
        {
            // Build metadata
            VectorOffset metadataVectorOffset = default;
            if (schema.HasMetadata)
            {
                Offset<Flatbuf.KeyValue>[] metadataOffsets = GetMetadataOffsets(schema.Metadata);
                metadataVectorOffset = Flatbuf.Schema.CreateCustomMetadataVector(Builder, metadataOffsets);
            }

            // Build fields
            var fieldOffsets = new Offset<Flatbuf.Field>[schema.FieldsList.Count];
            for (int i = 0; i < fieldOffsets.Length; i++)
            {
                Field field = schema.GetFieldByIndex(i);
                StringOffset fieldNameOffset = Builder.CreateString(field.Name);
                ArrowTypeFlatbufferBuilder.FieldType fieldType = _fieldTypeBuilder.BuildFieldType(field);

                VectorOffset fieldChildrenVectorOffset = GetChildrenFieldOffset(field);
                VectorOffset fieldMetadataVectorOffset = GetFieldMetadataOffset(field);
                Offset<Flatbuf.DictionaryEncoding> dictionaryOffset = GetDictionaryOffset(field);

                fieldOffsets[i] = Flatbuf.Field.CreateField(Builder,
                    fieldNameOffset, field.IsNullable, fieldType.Type, fieldType.Offset,
                    dictionaryOffset, fieldChildrenVectorOffset, fieldMetadataVectorOffset);
            }

            VectorOffset fieldsVectorOffset = Flatbuf.Schema.CreateFieldsVector(Builder, fieldOffsets);

            // Build schema

            Flatbuf.Endianness endianness = BitConverter.IsLittleEndian ? Flatbuf.Endianness.Little : Flatbuf.Endianness.Big;

            return Flatbuf.Schema.CreateSchema(
                Builder, endianness, fieldsVectorOffset, metadataVectorOffset);
        }

        private VectorOffset GetChildrenFieldOffset(Field field)
        {
            IArrowType targetDataType = field.DataType;
            if (targetDataType is ExtensionType extType)
                targetDataType = extType.StorageType;
            if (targetDataType is DictionaryType dictionaryType)
                targetDataType = dictionaryType.ValueType;

            if (!(targetDataType is NestedType type))
            {
                return default;
            }

            int childrenCount = type.Fields.Count;
            var children = new Offset<Flatbuf.Field>[childrenCount];

            for (int i = 0; i < childrenCount; i++)
            {
                Field childField = type.Fields[i];
                StringOffset childFieldNameOffset = Builder.CreateString(childField.Name);
                ArrowTypeFlatbufferBuilder.FieldType childFieldType = _fieldTypeBuilder.BuildFieldType(childField);

                VectorOffset childFieldChildrenVectorOffset = GetChildrenFieldOffset(childField);
                VectorOffset childFieldMetadataVectorOffset = GetFieldMetadataOffset(childField);
                Offset<Flatbuf.DictionaryEncoding> dictionaryOffset = GetDictionaryOffset(childField);

                children[i] = Flatbuf.Field.CreateField(Builder,
                    childFieldNameOffset, childField.IsNullable, childFieldType.Type, childFieldType.Offset,
                    dictionaryOffset, childFieldChildrenVectorOffset, childFieldMetadataVectorOffset);
            }

            return Builder.CreateVectorOfTables(children);
        }

        private VectorOffset GetFieldMetadataOffset(Field field)
        {
            IReadOnlyDictionary<string, string> metadata = field.Metadata;

            // Inject extension type metadata if the field type is/wraps an ExtensionType
            ExtensionType extType = field.DataType as ExtensionType;
            if (extType == null && field.DataType is DictionaryType dt && dt.ValueType is ExtensionType dext)
                extType = dext;

            if (extType != null)
            {
                // Merge extension metadata with existing field metadata
                var merged = metadata != null
                    ? new Dictionary<string, string>((IDictionary<string, string>)metadata)
                    : new Dictionary<string, string>();
                if (!merged.ContainsKey("ARROW:extension:name"))
                    merged["ARROW:extension:name"] = extType.Name;
                if (!merged.ContainsKey("ARROW:extension:metadata"))
                    merged["ARROW:extension:metadata"] = extType.ExtensionMetadata ?? "";
                metadata = merged;
            }

            if (metadata == null || metadata.Count == 0)
            {
                return default;
            }

            Offset<Flatbuf.KeyValue>[] metadataOffsets = GetMetadataOffsets(metadata);
            return Flatbuf.Field.CreateCustomMetadataVector(Builder, metadataOffsets);
        }

        private Offset<Flatbuf.DictionaryEncoding> GetDictionaryOffset(Field field)
        {
            IArrowType dataType = field.DataType is ExtensionType ext ? ext.StorageType : field.DataType;
            if (dataType.TypeId != ArrowTypeId.Dictionary)
            {
                return default;
            }

            long id = DictionaryMemo.GetOrAssignId(field);
            var dicType = dataType as DictionaryType;
            var indexType = dicType.IndexType as NumberType;

            Offset<Flatbuf.Int> indexOffset = Flatbuf.Int.CreateInt(Builder, indexType.BitWidth, indexType.IsSigned);
            return Flatbuf.DictionaryEncoding.CreateDictionaryEncoding(Builder, id, indexOffset, dicType.Ordered);
        }

        /// <summary>
        /// Builds the Message-level custom_metadata vector, or a default offset when there is none.
        /// </summary>
        private VectorOffset GetCustomMetadataOffset(IReadOnlyDictionary<string, string> customMetadata)
        {
            if (customMetadata == null || customMetadata.Count == 0)
            {
                return default;
            }

            Offset<Flatbuf.KeyValue>[] metadataOffsets = GetMetadataOffsets(customMetadata);
            return Flatbuf.Message.CreateCustomMetadataVector(Builder, metadataOffsets);
        }

        /// <summary>
        /// Validates that a caller-supplied custom metadata dictionary contains no null keys or values,
        /// so that failures are reported before anything is written rather than as an opaque exception
        /// from the FlatBuffer builder part-way through a message.
        /// </summary>
        private static void ValidateCustomMetadata(IReadOnlyDictionary<string, string> customMetadata)
        {
            if (customMetadata == null)
            {
                return;
            }

            foreach (KeyValuePair<string, string> metadatum in customMetadata)
            {
                if (metadatum.Key == null)
                {
                    throw new ArgumentException("Custom metadata must not contain null keys.", nameof(customMetadata));
                }
                if (metadatum.Value == null)
                {
                    throw new ArgumentException($"Custom metadata value for key '{metadatum.Key}' must not be null.", nameof(customMetadata));
                }
            }
        }

        private Offset<Flatbuf.KeyValue>[] GetMetadataOffsets(IReadOnlyDictionary<string, string> metadata)
        {
            Debug.Assert(metadata != null);
            Debug.Assert(metadata.Count > 0);

            Offset<Flatbuf.KeyValue>[] metadataOffsets = new Offset<Flatbuf.KeyValue>[metadata.Count];
            int index = 0;
            foreach (KeyValuePair<string, string> metadatum in metadata)
            {
                StringOffset keyOffset = Builder.CreateString(metadatum.Key);
                StringOffset valueOffset = Builder.CreateString(metadatum.Value);

                metadataOffsets[index++] = Flatbuf.KeyValue.CreateKeyValue(Builder, keyOffset, valueOffset);
            }

            return metadataOffsets;
        }

        private Offset<Flatbuf.Schema> WriteSchema(Schema schema)
        {
            Builder.Clear();

            // Build schema

            Offset<Flatbuf.Schema> schemaOffset = SerializeSchema(schema);

            // Build message

            WriteMessage(Flatbuf.MessageHeader.Schema, schemaOffset, 0);

            return schemaOffset;
        }

        private async ValueTask<Offset<Flatbuf.Schema>> WriteSchemaAsync(Schema schema, CancellationToken cancellationToken)
        {
            Builder.Clear();

            // Build schema

            Offset<Flatbuf.Schema> schemaOffset = SerializeSchema(schema);

            // Build message

            await WriteMessageAsync(Flatbuf.MessageHeader.Schema, schemaOffset, 0, default, cancellationToken)
                .ConfigureAwait(false);

            return schemaOffset;
        }

        /// <summary>
        /// Writes the message to the <see cref="BaseStream"/>.
        /// </summary>
        /// <returns>
        /// The number of bytes written to the stream.
        /// </returns>
        private protected long WriteMessage<T>(
            Flatbuf.MessageHeader headerType, Offset<T> headerOffset, long bodyLength,
            VectorOffset customMetadataOffset = default)
            where T : struct
        {
            Offset<Flatbuf.Message> messageOffset = Flatbuf.Message.CreateMessage(
                Builder, CurrentMetadataVersion, headerType, headerOffset.Value,
                bodyLength, customMetadataOffset);

            Builder.Finish(messageOffset.Value);

            ReadOnlyMemory<byte> messageData = Builder.DataBuffer.ToReadOnlyMemory(Builder.DataBuffer.Position, Builder.Offset);
            int messagePaddingLength = CalculatePadding(_options.SizeOfIpcLength + messageData.Length);

            WriteIpcMessageLength(messageData.Length + messagePaddingLength);

            BaseStream.Write(messageData);
            WritePadding(messagePaddingLength);

            checked
            {
                return _options.SizeOfIpcLength + messageData.Length + messagePaddingLength;
            }
        }

        /// <summary>
        /// Writes the message to the <see cref="BaseStream"/>.
        /// </summary>
        /// <returns>
        /// The number of bytes written to the stream.
        /// </returns>
        private protected virtual async ValueTask<long> WriteMessageAsync<T>(
            Flatbuf.MessageHeader headerType, Offset<T> headerOffset, long bodyLength,
            VectorOffset customMetadataOffset,
            CancellationToken cancellationToken)
            where T : struct
        {
            Offset<Flatbuf.Message> messageOffset = Flatbuf.Message.CreateMessage(
                Builder, CurrentMetadataVersion, headerType, headerOffset.Value,
                bodyLength, customMetadataOffset);

            Builder.Finish(messageOffset.Value);

            ReadOnlyMemory<byte> messageData = Builder.DataBuffer.ToReadOnlyMemory(Builder.DataBuffer.Position, Builder.Offset);
            int messagePaddingLength = CalculatePadding(_options.SizeOfIpcLength + messageData.Length);

            await WriteIpcMessageLengthAsync(messageData.Length + messagePaddingLength, cancellationToken)
                .ConfigureAwait(false);

            await BaseStream.WriteAsync(messageData, cancellationToken).ConfigureAwait(false);
            await WritePaddingAsync(messagePaddingLength).ConfigureAwait(false);

            checked
            {
                return _options.SizeOfIpcLength + messageData.Length + messagePaddingLength;
            }
        }

        private protected void WriteFlatBuffer()
        {
            ReadOnlyMemory<byte> segment = Builder.DataBuffer.ToReadOnlyMemory(Builder.DataBuffer.Position, Builder.Offset);

            BaseStream.Write(segment);
        }

        private protected async ValueTask WriteFlatBufferAsync(CancellationToken cancellationToken = default)
        {
            ReadOnlyMemory<byte> segment = Builder.DataBuffer.ToReadOnlyMemory(Builder.DataBuffer.Position, Builder.Offset);

            await BaseStream.WriteAsync(segment, cancellationToken).ConfigureAwait(false);
        }

        private void WriteIpcMessageLength(int length)
        {
            using (ArrayPool<byte>.Shared.RentReturn(_options.SizeOfIpcLength, out Memory<byte> buffer))
            {
                Memory<byte> currentBufferPosition = buffer;
                if (!_options.WriteLegacyIpcFormat)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(
                        currentBufferPosition.Span, MessageSerializer.IpcContinuationToken);
                    currentBufferPosition = currentBufferPosition.Slice(sizeof(int));
                }

                BinaryPrimitives.WriteInt32LittleEndian(currentBufferPosition.Span, length);
                BaseStream.Write(buffer);
            }
        }

        private async ValueTask WriteIpcMessageLengthAsync(int length, CancellationToken cancellationToken)
        {
            using (ArrayPool<byte>.Shared.RentReturn(_options.SizeOfIpcLength, out Memory<byte> buffer))
            {
                Memory<byte> currentBufferPosition = buffer;
                if (!_options.WriteLegacyIpcFormat)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(
                        currentBufferPosition.Span, MessageSerializer.IpcContinuationToken);
                    currentBufferPosition = currentBufferPosition.Slice(sizeof(int));
                }

                BinaryPrimitives.WriteInt32LittleEndian(currentBufferPosition.Span, length);
                await BaseStream.WriteAsync(buffer, cancellationToken).ConfigureAwait(false);
            }
        }

        protected int CalculatePadding(long offset, int alignment = 8)
        {
            long result = BitUtility.RoundUpToMultiplePowerOfTwo(offset, alignment) - offset;
            checked
            {
                return (int)result;
            }
        }

        private static int CalculatePaddedBufferLength(int length)
        {
            long result = BitUtility.RoundUpToMultiplePowerOfTwo(length, MemoryAllocator.DefaultAlignment);
            checked
            {
                return (int)result;
            }
        }

        private protected void WritePadding(int length)
        {
            if (length > 0)
            {
                BaseStream.Write(s_padding.AsMemory(0, Math.Min(s_padding.Length, length)));
            }
        }

        private protected ValueTask WritePaddingAsync(int length)
        {
            if (length > 0)
            {
                return BaseStream.WriteAsync(s_padding.AsMemory(0, Math.Min(s_padding.Length, length)));
            }

            return default;
        }

        public virtual void Dispose()
        {
            if (!_leaveOpen)
            {
                BaseStream.Dispose();
            }
            _fallbackCompressionStream.Dispose();
        }
    }

    internal static class DictionaryCollector
    {
        // Dictionary ids were assigned to the writer schema's own Field instances when the
        // schema was serialized, and DictionaryMemo keys on Field reference identity — a batch
        // built with its own (value-equal) Schema would be minted a fresh, undeclared id.
        // Resolve ids against the writer's schema; only take column data from the batch.
        internal static void Collect(Schema writerSchema, RecordBatch recordBatch, ref DictionaryMemo dictionaryMemo)
        {
            for (int i = 0; i < writerSchema.FieldsList.Count; i++)
            {
                Field field = writerSchema.GetFieldByIndex(i);
                IArrowArray array = recordBatch.Column(i);

                CollectDictionary(field, array.Data, ref dictionaryMemo);
            }
        }

        private static void CollectDictionary(Field field, ArrayData arrayData, ref DictionaryMemo dictionaryMemo)
        {
            IArrowType fieldType = field.DataType is ExtensionType ext ? ext.StorageType : field.DataType;
            if (fieldType is DictionaryType dictionaryType)
            {
                if (arrayData.Dictionary == null)
                {
                    throw new ArgumentException($"{nameof(arrayData.Dictionary)} must not be null");
                }
                arrayData.Dictionary.EnsureDataType(dictionaryType.ValueType.TypeId);

                IArrowArray dictionary = ArrowArrayFactory.BuildArray(arrayData.Dictionary);
                WalkChildren(dictionaryType.ValueType, dictionary.Data, ref dictionaryMemo);

                dictionaryMemo ??= new DictionaryMemo();
                long id = dictionaryMemo.GetOrAssignId(field);

                dictionaryMemo.AddOrReplaceDictionary(id, dictionary);
            }
            else
            {
                WalkChildren(fieldType, arrayData, ref dictionaryMemo);
            }
        }

        // writerType comes from the writer schema's type tree, so nested dictionary fields
        // resolve to the ids assigned at schema serialization, not the batch's own Fields.
        private static void WalkChildren(IArrowType writerType, ArrayData arrayData, ref DictionaryMemo dictionaryMemo)
        {
            ArrayData[] children = arrayData.Children;

            if (children == null)
            {
                return;
            }

            IArrowType walkType = writerType is ExtensionType ext ? ext.StorageType : writerType;
            if (walkType is NestedType nestedType)
            {
                for (int i = 0; i < nestedType.Fields.Count; i++)
                {
                    Field childField = nestedType.Fields[i];
                    ArrayData child = children[i];

                    CollectDictionary(childField, child, ref dictionaryMemo);
                }
            }
        }
    }
}
