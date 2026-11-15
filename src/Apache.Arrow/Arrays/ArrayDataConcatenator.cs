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
using System.Runtime.CompilerServices;
using Apache.Arrow.Memory;
using Apache.Arrow.Scalars;
using Apache.Arrow.Types;

namespace Apache.Arrow
{
    public class ArrayDataConcatenator
    {
        public static ArrayData Concatenate(IReadOnlyList<ArrayData> arrayDataList, MemoryAllocator allocator = default)
        {
            if (arrayDataList == null || arrayDataList.Count == 0)
            {
                return null;
            }

            if (arrayDataList.Count == 1)
            {
                // The result must stay valid after the input is disposed, so it takes its own references.
                return arrayDataList[0].Retain();
            }

            IArrowType type = arrayDataList[0].DataType;
            if (type is ExtensionType extensionType)
            {
                return ConcatenateExtension(extensionType, arrayDataList, allocator);
            }

            var arrowArrayConcatenationVisitor = new ArrayDataConcatenationVisitor(arrayDataList, allocator);

            try
            {
                type.Accept(arrowArrayConcatenationVisitor);
            }
            catch
            {
                arrowArrayConcatenationVisitor.ReleaseCreated();
                throw;
            }

            return arrowArrayConcatenationVisitor.Result;
        }

        private static ArrayData ConcatenateExtension(ExtensionType type, IReadOnlyList<ArrayData> arrayDataList, MemoryAllocator allocator)
        {
            var storageDataList = new List<ArrayData>(arrayDataList.Count);
            foreach (ArrayData arrayData in arrayDataList)
            {
                if (!(arrayData.DataType is ExtensionType otherType) ||
                    otherType.Name != type.Name ||
                    otherType.ExtensionMetadata != type.ExtensionMetadata)
                {
                    throw new ArgumentException(
                        $"Cannot concatenate extension type {type.Name} with {arrayData.DataType.Name}");
                }

                storageDataList.Add(new ArrayData(otherType.StorageType, arrayData.Length, arrayData.NullCount, arrayData.Offset, arrayData.Buffers, arrayData.Children, arrayData.Dictionary));
            }

            ArrayData storage = Concatenate(storageDataList, allocator);
            try
            {
                return new ArrayData(type, storage.Length, storage.NullCount, storage.Offset, storage.Buffers, storage.Children, storage.Dictionary);
            }
            catch
            {
                storage.Dispose();
                throw;
            }
        }

        private class ArrayDataConcatenationVisitor :
            IArrowTypeVisitor<BooleanType>,
            IArrowTypeVisitor<FixedWidthType>,
            IArrowTypeVisitor<NullType>,
            IArrowTypeVisitor<DictionaryType>,
            IArrowTypeVisitor<BinaryType>,
            IArrowTypeVisitor<BinaryViewType>,
            IArrowTypeVisitor<StringType>,
            IArrowTypeVisitor<StringViewType>,
            IArrowTypeVisitor<ListType>,
            IArrowTypeVisitor<ListViewType>,
            IArrowTypeVisitor<FixedSizeListType>,
            IArrowTypeVisitor<StructType>,
            IArrowTypeVisitor<UnionType>,
            IArrowTypeVisitor<LargeBinaryType>,
            IArrowTypeVisitor<LargeStringType>,
            IArrowTypeVisitor<LargeListType>,
            IArrowTypeVisitor<LargeListViewType>,
            IArrowTypeVisitor<MapType>,
            IArrowTypeVisitor<RunEndEncodedType>
        {
            public ArrayData Result { get; private set; }
            private readonly IReadOnlyList<ArrayData> _arrayDataList;
            private readonly int _totalLength;
            private readonly int _totalNullCount;
            private readonly MemoryAllocator _allocator;

            // Everything this visitor creates (buffers, references to existing data and nested
            // results) until it is part of Result, so that a failure partway through can release
            // it. The local cleanup in the Visit methods may already have released some of them;
            // releasing them again does nothing, because a buffer's copies share one handle, which
            // releases its memory only once.
            private readonly List<IDisposable> _created = new List<IDisposable>();

            public ArrayDataConcatenationVisitor(IReadOnlyList<ArrayData> arrayDataList, MemoryAllocator allocator = default)
            {
                _arrayDataList = arrayDataList;
                _allocator = allocator;

                foreach (ArrayData arrayData in _arrayDataList)
                {
                    _totalLength += arrayData.Length;
                    _totalNullCount += arrayData.GetNullCount();
                }
            }

            /// <summary>
            /// Releases everything created so far, when concatenation fails. The inputs are untouched.
            /// </summary>
            public void ReleaseCreated()
            {
                for (int i = _created.Count - 1; i >= 0; i--)
                {
                    _created[i].Dispose();
                }
                _created.Clear();
            }

            private ArrowBuffer Track(ArrowBuffer buffer)
            {
                _created.Add(buffer);
                return buffer;
            }

            private ArrayData Track(ArrayData data)
            {
                if (data != null)
                {
                    _created.Add(data);
                }
                return data;
            }

            public void Visit(BooleanType type)
            {
                CheckData(type, 2);
                ArrowBuffer validityBuffer = ConcatenateValidityBuffer();
                ArrowBuffer valueBuffer = ConcatenateBitmapBuffer(1);

                Result = new ArrayData(type, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { validityBuffer, valueBuffer });
            }

            public void Visit(FixedWidthType type)
            {
                CheckData(type, 2);
                var resolvedType = CheckAndResolveFixedWidthType(type);
                ArrowBuffer validityBuffer = ConcatenateValidityBuffer();
                ArrowBuffer valueBuffer = ConcatenateFixedWidthTypeValueBuffer(1, resolvedType);

                Result = new ArrayData(resolvedType, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { validityBuffer, valueBuffer });
            }

            public void Visit(NullType type)
            {
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    arrayData.EnsureDataType(type.TypeId);
                }

                // A null array has no buffers; every slot is null.
                Result = new ArrayData(type, _totalLength, _totalLength, 0, System.Array.Empty<ArrowBuffer>());
            }

            public void Visit(DictionaryType type)
            {
                CheckData(type, 2);
                var indexType = (IntegerType)type.IndexType;

                // Inputs with no rows don't contribute any dictionary entries.
                var contributing = new List<ArrayData>(_arrayDataList.Count);
                bool allOrdered = true;
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    var otherType = (DictionaryType)arrayData.DataType;
                    allOrdered &= otherType.Ordered;
                    if (otherType.IndexType.TypeId != indexType.TypeId)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate dictionary arrays with different index types: {indexType.Name} vs {otherType.IndexType.Name}");
                    }
                    if (otherType.ValueType.TypeId != type.ValueType.TypeId)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate dictionary arrays with different value types: {type.ValueType.Name} vs {otherType.ValueType.Name}");
                    }
                    if (arrayData.Dictionary == null)
                    {
                        throw new ArgumentException("Cannot concatenate a dictionary array that has no dictionary.");
                    }

                    if (arrayData.Length > 0)
                    {
                        contributing.Add(arrayData);
                    }
                }

                ArrayData firstDictionary = (contributing.Count > 0 ? contributing[0] : _arrayDataList[0]).Dictionary;
                bool sharedDictionary = true;
                foreach (ArrayData arrayData in contributing)
                {
                    if (!SharesContents(firstDictionary, arrayData.Dictionary))
                    {
                        sharedDictionary = false;
                        break;
                    }
                }

                if (sharedDictionary)
                {
                    ArrayData resultDictionary = ResolveSharedDictionary(firstDictionary, contributing.Count > 0);
                    // The result reuses a dictionary every input describes, so it is ordered
                    // only if every input says that dictionary is ordered.
                    DictionaryType sharedType = type.Ordered == allOrdered && ReferenceEquals(resultDictionary.DataType, type.ValueType)
                        ? type
                        : new DictionaryType(type.IndexType, resultDictionary.DataType, allOrdered);
                    ArrowBuffer sharedValidityBuffer = ArrowBuffer.Empty;
                    ArrowBuffer indexBuffer;
                    try
                    {
                        sharedValidityBuffer = ConcatenateValidityBuffer();
                        indexBuffer = ConcatenateFixedWidthTypeValueBuffer(1, type);
                    }
                    catch
                    {
                        sharedValidityBuffer.Dispose();
                        resultDictionary.Dispose();
                        throw;
                    }

                    Result = new ArrayData(sharedType, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { sharedValidityBuffer, indexBuffer }, null, resultDictionary);
                    return;
                }

                // Append the dictionaries end to end and shift each input's indices past the
                // entries of the dictionaries before it. Empty inputs still pass a zero-length
                // slice so their dictionary value types are checked and widened too.
                // Nothing shows that the appended entries are in order, so the result is never ordered.
                var dictionaries = new List<ArrayData>(_arrayDataList.Count);
                long dictionaryLength = 0;
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    if (arrayData.Length == 0)
                    {
                        dictionaries.Add(arrayData.Dictionary.Slice(0, 0));
                    }
                    else
                    {
                        dictionaries.Add(arrayData.Dictionary);
                        dictionaryLength += arrayData.Dictionary.Length;
                    }
                }

                if (dictionaryLength - 1 > MaxIndexValue(indexType))
                {
                    throw new OverflowException(
                        $"Cannot concatenate dictionary arrays: the combined dictionary has {dictionaryLength} entries, which is more than index type {indexType.Name} can address.");
                }

                // Concatenate the dictionaries first: it can throw, and nothing else has been allocated yet.
                ArrayData combinedDictionary = Track(Concatenate(dictionaries, _allocator));
                ArrowBuffer validityBuffer = ArrowBuffer.Empty;
                ArrowBuffer shiftedIndexBuffer;
                try
                {
                    validityBuffer = ConcatenateValidityBuffer();
                    shiftedIndexBuffer = ConcatenateShiftedIndexBuffer(indexType);
                }
                catch
                {
                    validityBuffer.Dispose();
                    combinedDictionary.Dispose();
                    throw;
                }

                var combinedType = !type.Ordered && ReferenceEquals(combinedDictionary.DataType, type.ValueType)
                    ? type
                    : new DictionaryType(type.IndexType, combinedDictionary.DataType, false);
                Result = new ArrayData(combinedType, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { validityBuffer, shiftedIndexBuffer }, null, combinedDictionary);
            }

            private ArrayData ResolveSharedDictionary(ArrayData firstDictionary, bool hasContributing)
            {
                bool allSameInstance = true;
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    if (!ReferenceEquals(arrayData.Dictionary, firstDictionary))
                    {
                        allSameInstance = false;
                        break;
                    }
                }

                if (allSameInstance)
                {
                    return Track(firstDictionary.Retain());
                }

                // Validate all inputs' dictionary value types (including empty inputs) via normal concatenation.
                var emptyDictionaries = new List<ArrayData>(_arrayDataList.Count);
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    emptyDictionaries.Add(arrayData.Dictionary.Slice(0, 0));
                }

                ArrayData validated = Track(Concatenate(emptyDictionaries, _allocator));
                if (MatchesResolvedType(firstDictionary.DataType, validated.DataType))
                {
                    validated.Dispose();
                    return Track(firstDictionary.Retain());
                }

                if (!hasContributing)
                {
                    return validated;
                }

                // An input widened or changed the value type (e.g. decimal precision);
                // rebuild the single shared dictionary with the resolved type without adding empty-input entries.
                validated.Dispose();
                var resolvedInputs = new List<ArrayData>(_arrayDataList.Count);
                bool addedFirst = false;
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    if (!addedFirst && ReferenceEquals(arrayData.Dictionary, firstDictionary))
                    {
                        resolvedInputs.Add(firstDictionary);
                        addedFirst = true;
                    }
                    else
                    {
                        resolvedInputs.Add(arrayData.Dictionary.Slice(0, 0));
                    }
                }

                return Track(Concatenate(resolvedInputs, _allocator));
            }

            private static bool MatchesResolvedType(IArrowType current, IArrowType resolved)
            {
                if (ReferenceEquals(current, resolved))
                {
                    return true;
                }

                if (current.TypeId != resolved.TypeId)
                {
                    return false;
                }

                switch (current)
                {
                    case Decimal32Type d:
                        return d.Precision == ((Decimal32Type)resolved).Precision && d.Scale == ((Decimal32Type)resolved).Scale;
                    case Decimal64Type d:
                        return d.Precision == ((Decimal64Type)resolved).Precision && d.Scale == ((Decimal64Type)resolved).Scale;
                    case Decimal128Type d:
                        return d.Precision == ((Decimal128Type)resolved).Precision && d.Scale == ((Decimal128Type)resolved).Scale;
                    case Decimal256Type d:
                        return d.Precision == ((Decimal256Type)resolved).Precision && d.Scale == ((Decimal256Type)resolved).Scale;
                    case DictionaryType d:
                        var otherDict = (DictionaryType)resolved;
                        return d.Ordered == otherDict.Ordered &&
                            MatchesResolvedType(d.IndexType, otherDict.IndexType) &&
                            MatchesResolvedType(d.ValueType, otherDict.ValueType);
                    case MapType m:
                        // Reusing a single shared dictionary does not merge separate maps, so keep KeySorted.
                        var otherMap = (MapType)resolved;
                        return MatchesResolvedType(m.KeyField.DataType, otherMap.KeyField.DataType) &&
                            MatchesResolvedType(m.ValueField.DataType, otherMap.ValueField.DataType);
                    case NestedType n:
                        var otherNested = (NestedType)resolved;
                        if (n.Fields.Count != otherNested.Fields.Count)
                        {
                            return false;
                        }
                        for (int i = 0; i < n.Fields.Count; i++)
                        {
                            if (!MatchesResolvedType(n.Fields[i].DataType, otherNested.Fields[i].DataType))
                            {
                                return false;
                            }
                        }
                        return true;
                    default:
                        return true;
                }
            }

            private static bool SharesContents(ArrayData left, ArrayData right)
            {
                if (ReferenceEquals(left, right))
                {
                    return true;
                }

                // Distinct ArrayData objects can still view the same memory, e.g. after Retain or SliceShared.
                if (left == null || right == null ||
                    left.DataType.TypeId != right.DataType.TypeId ||
                    left.Length != right.Length ||
                    left.Offset != right.Offset ||
                    left.Buffers.Length != right.Buffers.Length ||
                    (left.Children?.Length ?? 0) != (right.Children?.Length ?? 0))
                {
                    return false;
                }

                for (int i = 0; i < left.Buffers.Length; i++)
                {
                    if (left.Buffers[i].Span != right.Buffers[i].Span)
                    {
                        return false;
                    }
                }

                for (int i = 0; i < (left.Children?.Length ?? 0); i++)
                {
                    if (!SharesContents(left.Children[i], right.Children[i]))
                    {
                        return false;
                    }
                }

                return left.Dictionary == null && right.Dictionary == null ||
                    SharesContents(left.Dictionary, right.Dictionary);
            }

            private static long MaxIndexValue(IntegerType indexType) => indexType.TypeId switch
            {
                ArrowTypeId.Int8 => sbyte.MaxValue,
                ArrowTypeId.UInt8 => byte.MaxValue,
                ArrowTypeId.Int16 => short.MaxValue,
                ArrowTypeId.UInt16 => ushort.MaxValue,
                ArrowTypeId.Int32 => int.MaxValue,
                ArrowTypeId.UInt32 => uint.MaxValue,
                _ => long.MaxValue,
            };

            private ArrowBuffer ConcatenateShiftedIndexBuffer(IntegerType indexType)
            {
                int byteLength = checked(_totalLength * (indexType.BitWidth / 8));
                IMemoryOwner<byte> owner = AllocateBuffer(byteLength, out Span<byte> destination);
                try
                {
                    int byteWidth = indexType.BitWidth / 8;
                    int position = 0;
                    long shift = 0;

                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        if (arrayData.Length == 0)
                        {
                            continue;
                        }

                        ReadOnlySpan<byte> validity = arrayData.Buffers[0].Span;
                        bool allNull = validity.Length == 0 && arrayData.GetNullCount() == arrayData.Length;
                        ReadOnlySpan<byte> source = arrayData.Buffers[1].Span.Slice(arrayData.Offset * byteWidth, arrayData.Length * byteWidth);

                        for (int i = 0; i < arrayData.Length; i++)
                        {
                            bool isValid = validity.Length == 0 ? !allNull : BitUtility.GetBit(validity, arrayData.Offset + i);
                            // A null slot's index is unspecified and may not be in range, so write 0 instead of shifting it.
                            long index = isValid ? ReadIndex(source, indexType.TypeId, i) + shift : 0;
                            WriteIndex(destination, indexType.TypeId, position++, index);
                        }

                        shift += arrayData.Dictionary.Length;
                    }
                }
                catch
                {
                    owner.Dispose();
                    throw;
                }

                return BuildBuffer(owner, byteLength);
            }

            private static long ReadIndex(ReadOnlySpan<byte> source, ArrowTypeId typeId, int i) => typeId switch
            {
                ArrowTypeId.Int8 => source.CastTo<sbyte>()[i],
                ArrowTypeId.UInt8 => source[i],
                ArrowTypeId.Int16 => source.CastTo<short>()[i],
                ArrowTypeId.UInt16 => source.CastTo<ushort>()[i],
                ArrowTypeId.Int32 => source.CastTo<int>()[i],
                ArrowTypeId.UInt32 => source.CastTo<uint>()[i],
                ArrowTypeId.Int64 => source.CastTo<long>()[i],
                _ => checked((long)source.CastTo<ulong>()[i]),
            };

            private static void WriteIndex(Span<byte> destination, ArrowTypeId typeId, int i, long value)
            {
                switch (typeId)
                {
                    case ArrowTypeId.Int8: destination.CastTo<sbyte>()[i] = (sbyte)value; break;
                    case ArrowTypeId.UInt8: destination[i] = (byte)value; break;
                    case ArrowTypeId.Int16: destination.CastTo<short>()[i] = (short)value; break;
                    case ArrowTypeId.UInt16: destination.CastTo<ushort>()[i] = (ushort)value; break;
                    case ArrowTypeId.Int32: destination.CastTo<int>()[i] = (int)value; break;
                    case ArrowTypeId.UInt32: destination.CastTo<uint>()[i] = (uint)value; break;
                    case ArrowTypeId.Int64: destination.CastTo<long>()[i] = value; break;
                    default: destination.CastTo<ulong>()[i] = (ulong)value; break;
                }
            }

            public void Visit(BinaryType type) => ConcatenateVariableBinaryArrayData(type);

            public void Visit(BinaryViewType type) => ConcatenateBinaryViewArrayData(type);

            public void Visit(StringType type) => ConcatenateVariableBinaryArrayData(type);

            public void Visit(StringViewType type) => ConcatenateBinaryViewArrayData(type);

            public void Visit(LargeBinaryType type) => ConcatenateLargeVariableBinaryArrayData(type);

            public void Visit(LargeStringType type) => ConcatenateLargeVariableBinaryArrayData(type);

            public void Visit(LargeListType type) => ConcatenateLargeLists(type);

            public void Visit(LargeListViewType type)
            {
                CheckData(type, 3);
                CheckListChildCompatibility(type);

                var children = new List<ArrayData>(_arrayDataList.Count);
                int offsetsByteLength = checked(_totalLength * sizeof(long));
                IMemoryOwner<byte> offsetsOwner = AllocateBuffer(offsetsByteLength, out Span<byte> offsetsBytes);
                ArrayData combinedChild;
                try
                {
                    Span<long> destination = offsetsBytes.CastTo<long>();
                    int position = 0;
                    long baseOffset = 0;

                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        var child = arrayData.Children[0];
                        if (arrayData.Length == 0)
                        {
                            children.Add(child.Slice(0, 0));
                            continue;
                        }

                        ReadOnlySpan<long> offsets = arrayData.Buffers[1].Span.CastTo<long>().Slice(arrayData.Offset, arrayData.Length);
                        ReadOnlySpan<long> sizes = arrayData.Buffers[2].Span.CastTo<long>().Slice(arrayData.Offset, arrayData.Length);
                        long minOffset = 0;
                        long maxEnd = 0;
                        bool hasNonEmptyValue = false;

                        for (int i = 0; i < arrayData.Length; ++i)
                        {
                            if (sizes[i] > 0)
                            {
                                minOffset = hasNonEmptyValue ? Math.Min(minOffset, offsets[i]) : offsets[i];
                                maxEnd = Math.Max(maxEnd, offsets[i] + sizes[i]);
                                hasNonEmptyValue = true;
                            }
                        }

                        if (!hasNonEmptyValue)
                        {
                            destination.Slice(position, offsets.Length).Fill(baseOffset);
                            position += offsets.Length;

                            children.Add(child.Slice(0, 0));
                            continue;
                        }

                        for (int i = 0; i < offsets.Length; ++i)
                        {
                            destination[position++] = baseOffset + offsets[i] - minOffset;
                        }

                        var childLength = maxEnd - minOffset;
                        if (minOffset != 0 || childLength != child.Length)
                        {
                            child = child.Slice(checked((int)minOffset), checked((int)childLength));
                        }

                        baseOffset += childLength;
                        children.Add(child);
                    }

                    combinedChild = Track(Concatenate(children, _allocator));
                }
                catch
                {
                    offsetsOwner.Dispose();
                    throw;
                }

                ArrowBuffer offsetBuffer = BuildBuffer(offsetsOwner, offsetsByteLength);
                ArrowBuffer validityBuffer = ArrowBuffer.Empty;
                ArrowBuffer sizesBuffer;
                try
                {
                    validityBuffer = ConcatenateValidityBuffer();
                    sizesBuffer = ConcatenateFixedWidthTypeValueBuffer(2, Int64Type.Default);
                }
                catch
                {
                    validityBuffer.Dispose();
                    offsetBuffer.Dispose();
                    combinedChild.Dispose();
                    throw;
                }

                LargeListViewType resultType = ReferenceEquals(combinedChild.DataType, type.ValueDataType)
                    ? type
                    : new LargeListViewType(WithDataType(type.ValueField, combinedChild.DataType));

                Result = new ArrayData(resultType, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { validityBuffer, offsetBuffer, sizesBuffer }, new[] { combinedChild });
            }

            public void Visit(ListType type) => ConcatenateLists(type);

            public void Visit(ListViewType type)
            {
                CheckData(type, 3);
                CheckListChildCompatibility(type);

                var children = new List<ArrayData>(_arrayDataList.Count);
                int offsetsByteLength = checked(_totalLength * sizeof(int));
                IMemoryOwner<byte> offsetsOwner = AllocateBuffer(offsetsByteLength, out Span<byte> offsetsBytes);
                ArrayData combinedChild;
                try
                {
                    Span<int> destination = offsetsBytes.CastTo<int>();
                    int position = 0;
                    int baseOffset = 0;

                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        var child = arrayData.Children[0];
                        if (arrayData.Length == 0)
                        {
                            children.Add(child.Slice(0, 0));
                            continue;
                        }

                        ReadOnlySpan<int> offsets = arrayData.Buffers[1].Span.CastTo<int>().Slice(arrayData.Offset, arrayData.Length);
                        ReadOnlySpan<int> sizes = arrayData.Buffers[2].Span.CastTo<int>().Slice(arrayData.Offset, arrayData.Length);
                        int minOffset = 0;
                        int maxEnd = 0;
                        bool hasNonEmptyValue = false;

                        for (int i = 0; i < arrayData.Length; ++i)
                        {
                            if (sizes[i] > 0)
                            {
                                minOffset = hasNonEmptyValue ? Math.Min(minOffset, offsets[i]) : offsets[i];
                                maxEnd = Math.Max(maxEnd, offsets[i] + sizes[i]);
                                hasNonEmptyValue = true;
                            }
                        }

                        if (!hasNonEmptyValue)
                        {
                            destination.Slice(position, offsets.Length).Fill(baseOffset);
                            position += offsets.Length;

                            children.Add(child.Slice(0, 0));
                            continue;
                        }

                        for (int i = 0; i < offsets.Length; ++i)
                        {
                            destination[position++] = baseOffset + offsets[i] - minOffset;
                        }

                        var childLength = maxEnd - minOffset;
                        if (minOffset != 0 || childLength != child.Length)
                        {
                            child = child.Slice(minOffset, childLength);
                        }

                        baseOffset += childLength;
                        children.Add(child);
                    }

                    combinedChild = Track(Concatenate(children, _allocator));
                }
                catch
                {
                    offsetsOwner.Dispose();
                    throw;
                }

                ArrowBuffer offsetBuffer = BuildBuffer(offsetsOwner, offsetsByteLength);
                ArrowBuffer validityBuffer = ArrowBuffer.Empty;
                ArrowBuffer sizesBuffer;
                try
                {
                    validityBuffer = ConcatenateValidityBuffer();
                    sizesBuffer = ConcatenateFixedWidthTypeValueBuffer(2, Int32Type.Default);
                }
                catch
                {
                    validityBuffer.Dispose();
                    offsetBuffer.Dispose();
                    combinedChild.Dispose();
                    throw;
                }

                ListViewType resultType = ReferenceEquals(combinedChild.DataType, type.ValueDataType)
                    ? type
                    : new ListViewType(WithDataType(type.ValueField, combinedChild.DataType));

                Result = new ArrayData(resultType, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { validityBuffer, offsetBuffer, sizesBuffer }, new[] { combinedChild });
            }

            public void Visit(FixedSizeListType type)
            {
                CheckData(type, 1);
                CheckFixedSizeListCompatibility(type);
                CheckListChildCompatibility(type);
                var listSize = type.ListSize;

                var children = new List<ArrayData>(_arrayDataList.Count);
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    var offset = arrayData.Offset;
                    var length = arrayData.Length;
                    var child = arrayData.Children[0];
                    if (length == 0)
                    {
                        child = child.Slice(0, 0);
                    }
                    else if (offset != 0 || child.Length != length * listSize)
                    {
                        child = child.Slice(offset * listSize, length * listSize);
                    }

                    children.Add(child);
                }

                ArrayData combinedChild = Track(Concatenate(children, _allocator));
                ArrowBuffer validityBuffer;
                try
                {
                    validityBuffer = ConcatenateValidityBuffer();
                }
                catch
                {
                    combinedChild.Dispose();
                    throw;
                }

                FixedSizeListType resultType = ReferenceEquals(combinedChild.DataType, type.ValueDataType)
                    ? type
                    : new FixedSizeListType(WithDataType(type.ValueField, combinedChild.DataType), listSize);

                Result = new ArrayData(resultType, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { validityBuffer }, new[] { combinedChild });
            }

            public void Visit(StructType type)
            {
                CheckData(type, 1);
                CheckStructCompatibility(type);

                var children = ConcatenateFieldChildren(type.Fields.Count, SelectSlicedChildren);
                ArrowBuffer validityBuffer;
                try
                {
                    validityBuffer = ConcatenateValidityBuffer();
                }
                catch
                {
                    DisposeAll(children);
                    throw;
                }

                Field[] updatedFields = ResolveFields(type.Fields, children);
                StructType resultType = updatedFields == null ? type : new StructType(updatedFields);

                Result = new ArrayData(resultType, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { validityBuffer }, children);
            }

            public void Visit(UnionType type)
            {
                int bufferCount = type.Mode switch
                {
                    UnionMode.Sparse => 1,
                    UnionMode.Dense => 2,
                    _ => throw new InvalidOperationException("TODO"),
                };

                foreach (ArrayData arrayData in _arrayDataList)
                {
                    arrayData.EnsureDataType(type.TypeId);
                }

                CheckUnionCompatibility(type);
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    arrayData.EnsureBufferCount(bufferCount);
                }

                // For non-empty dense inputs, offsets aren't adjusted so they reference the unsliced child arrays.
                // Empty dense inputs still pass zero-length child slices so unused backing children aren't merged.
                Func<int, List<ArrayData>> selectChildren = type.Mode == UnionMode.Sparse
                    ? SelectSlicedChildren
                    : SelectChildren;
                var children = ConcatenateFieldChildren(type.Fields.Count, selectChildren);

                ArrowBuffer[] buffers = new ArrowBuffer[bufferCount];
                try
                {
                    buffers[0] = ConcatenateUnionTypeBuffer();
                    if (bufferCount > 1)
                    {
                        buffers[1] = ConcatenateUnionOffsetBuffer();
                    }
                }
                catch
                {
                    buffers[0].Dispose();
                    DisposeAll(children);
                    throw;
                }

                Field[] updatedFields = ResolveFields(type.Fields, children);
                UnionType resultType = updatedFields == null ? type : new UnionType(updatedFields, type.TypeIds, type.Mode);

                Result = new ArrayData(resultType, _totalLength, _totalNullCount, 0, buffers, children);
            }

            public void Visit(MapType type)
            {
                CheckData(type, 2);
                CheckMapCompatibility(type);

                List<ArrayData> slicedEntries = SliceListChildren();
                var keyChildren = new List<ArrayData>(_arrayDataList.Count);
                var valueChildren = new List<ArrayData>(_arrayDataList.Count);
                int entriesTotalLength = 0;
                int entriesTotalNullCount = 0;
                foreach (ArrayData entries in slicedEntries)
                {
                    entriesTotalLength += entries.Length;
                    entriesTotalNullCount += entries.GetNullCount();
                    keyChildren.Add(SliceChild(entries, 0));
                    valueChildren.Add(SliceChild(entries, 1));
                }

                ArrayData combinedKeys = Track(Concatenate(keyChildren, _allocator));
                ArrayData combinedValues = null;
                ArrowBuffer entriesValidityBuffer = ArrowBuffer.Empty;
                ArrowBuffer validityBuffer = ArrowBuffer.Empty;
                ArrowBuffer offsetBuffer;
                try
                {
                    combinedValues = Track(Concatenate(valueChildren, _allocator));
                    entriesValidityBuffer = ConcatenateValidityBuffer(slicedEntries, entriesTotalLength, entriesTotalNullCount);
                    validityBuffer = ConcatenateValidityBuffer();
                    offsetBuffer = ConcatenateOffsetBuffer();
                }
                catch
                {
                    validityBuffer.Dispose();
                    entriesValidityBuffer.Dispose();
                    combinedValues?.Dispose();
                    combinedKeys.Dispose();
                    throw;
                }

                ArrayData[] entryChildren = new[] { combinedKeys, combinedValues };
                var firstEntriesType = (StructType)_arrayDataList[0].Children[0].DataType;
                Field[] updatedEntriesFields = ResolveFields(firstEntriesType.Fields, entryChildren);
                StructType entriesType = updatedEntriesFields == null ? firstEntriesType : new StructType(updatedEntriesFields);

                Field[] updatedMapFields = ResolveFields(type.KeyValueType.Fields, entryChildren);
                MapType resultType = updatedMapFields == null
                    ? type.UnsortedKey() /* Can't tell if the output is still sorted */
                    : new MapType(
                        WithDataType(
                            type.Fields[0],
                            ReferenceEquals(firstEntriesType, type.KeyValueType) ? entriesType : new StructType(updatedMapFields)),
                        keySorted: false);

                var combinedEntries = new ArrayData(
                    entriesType, entriesTotalLength, entriesTotalNullCount, 0,
                    new ArrowBuffer[] { entriesValidityBuffer }, entryChildren);

                Result = new ArrayData(
                    resultType, _totalLength, _totalNullCount, 0,
                    new ArrowBuffer[] { validityBuffer, offsetBuffer }, new[] { combinedEntries });
            }

            public void Visit(RunEndEncodedType type)
            {
                ArrowTypeId runEndsTypeId = type.RunEndsDataType.TypeId;
                if (runEndsTypeId != ArrowTypeId.Int16 &&
                    runEndsTypeId != ArrowTypeId.Int32 &&
                    runEndsTypeId != ArrowTypeId.Int64)
                {
                    throw new InvalidOperationException(
                        $"Run-ends array must be Int16, Int32, or Int64, but got {runEndsTypeId}");
                }

                var slicedValues = new List<ArrayData>(_arrayDataList.Count);
                ArrowBuffer.Builder<short> int16Builder = null;
                ArrowBuffer.Builder<int> int32Builder = null;
                ArrowBuffer.Builder<long> int64Builder = null;

                switch (runEndsTypeId)
                {
                    case ArrowTypeId.Int16: int16Builder = new ArrowBuffer.Builder<short>(0, _allocator); break;
                    case ArrowTypeId.Int32: int32Builder = new ArrowBuffer.Builder<int>(0, _allocator); break;
                    case ArrowTypeId.Int64: int64Builder = new ArrowBuffer.Builder<long>(0, _allocator); break;
                }

                long baseOffset = 0;
                int physicalRunCount = 0;

                foreach (ArrayData arrayData in _arrayDataList)
                {
                    arrayData.EnsureDataType(type.TypeId);

                    ArrayData runEndsData = arrayData.Children[0];
                    ArrayData valuesData = arrayData.Children[1];

                    if (runEndsData.DataType.TypeId != runEndsTypeId)
                    {
                        throw new ArgumentException(
                            $"All run-end encoded arrays must have the same run-ends type. Expected <{runEndsTypeId}> but got <{runEndsData.DataType.TypeId}>.");
                    }
                    if (valuesData.DataType.TypeId != type.ValuesDataType.TypeId)
                    {
                        throw new ArgumentException(
                            $"All run-end encoded arrays must have the same values type. Expected <{type.ValuesDataType.TypeId}> but got <{valuesData.DataType.TypeId}>.");
                    }

                    var otherType = (RunEndEncodedType)arrayData.DataType;
                    if (otherType.RunEndsField.IsNullable != type.RunEndsField.IsNullable)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate {type.Name} arrays with different run-ends nullability: {FormatNullability(type.RunEndsField.IsNullable)} vs {FormatNullability(otherType.RunEndsField.IsNullable)}");
                    }
                    if (otherType.ValuesField.IsNullable != type.ValuesField.IsNullable)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate {type.Name} arrays with different values nullability: {FormatNullability(type.ValuesField.IsNullable)} vs {FormatNullability(otherType.ValuesField.IsNullable)}");
                    }

                    if (arrayData.Length == 0)
                    {
                        slicedValues.Add(valuesData.Slice(0, 0));
                        continue;
                    }

                    int logicalOffset = arrayData.Offset;
                    int logicalLength = arrayData.Length;
                    int logicalEnd = logicalOffset + logicalLength;

                    int physicalStart;
                    int physicalEndExclusive;

                    switch (runEndsTypeId)
                    {
                        case ArrowTypeId.Int16:
                            {
                                ReadOnlySpan<short> re = runEndsData.Buffers[1].Span.CastTo<short>()
                                    .Slice(runEndsData.Offset, runEndsData.Length);
                                physicalStart = FindPhysicalStartInt16(re, logicalOffset);
                                physicalEndExclusive = FindPhysicalEndExclusiveInt16(re, logicalEnd, physicalStart);
                                for (int p = physicalStart; p < physicalEndExclusive; p++)
                                {
                                    int adjustedEnd = Math.Min((int)re[p], logicalEnd) - logicalOffset;
                                    int16Builder.Append(checked((short)(baseOffset + adjustedEnd)));
                                }
                                break;
                            }
                        case ArrowTypeId.Int32:
                            {
                                ReadOnlySpan<int> re = runEndsData.Buffers[1].Span.CastTo<int>()
                                    .Slice(runEndsData.Offset, runEndsData.Length);
                                physicalStart = FindPhysicalStartInt32(re, logicalOffset);
                                physicalEndExclusive = FindPhysicalEndExclusiveInt32(re, logicalEnd, physicalStart);
                                for (int p = physicalStart; p < physicalEndExclusive; p++)
                                {
                                    int adjustedEnd = Math.Min(re[p], logicalEnd) - logicalOffset;
                                    int32Builder.Append(checked((int)(baseOffset + adjustedEnd)));
                                }
                                break;
                            }
                        default: // Int64
                            {
                                ReadOnlySpan<long> re = runEndsData.Buffers[1].Span.CastTo<long>()
                                    .Slice(runEndsData.Offset, runEndsData.Length);
                                physicalStart = FindPhysicalStartInt64(re, logicalOffset);
                                physicalEndExclusive = FindPhysicalEndExclusiveInt64(re, logicalEnd, physicalStart);
                                for (int p = physicalStart; p < physicalEndExclusive; p++)
                                {
                                    long adjustedEnd = Math.Min(re[p], (long)logicalEnd) - logicalOffset;
                                    int64Builder.Append(baseOffset + adjustedEnd);
                                }
                                break;
                            }
                    }

                    int physicalCount = physicalEndExclusive - physicalStart;
                    physicalRunCount += physicalCount;
                    slicedValues.Add(valuesData.Slice(physicalStart, physicalCount));
                    baseOffset += logicalLength;
                }

                ArrayData valuesResult = Track(Concatenate(slicedValues, _allocator));
                ArrowBuffer runEndsValueBuffer = Track(runEndsTypeId switch
                {
                    ArrowTypeId.Int16 => int16Builder.Build(_allocator),
                    ArrowTypeId.Int32 => int32Builder.Build(_allocator),
                    _ => int64Builder.Build(_allocator),
                });

                int16Builder?.Dispose();
                int32Builder?.Dispose();
                int64Builder?.Dispose();

                ArrayData runEndsResult = new ArrayData(
                    type.RunEndsDataType, physicalRunCount, 0, 0,
                    new[] { ArrowBuffer.Empty, runEndsValueBuffer });

                RunEndEncodedType resultType = ReferenceEquals(valuesResult.DataType, type.ValuesDataType)
                    ? type
                    : new RunEndEncodedType(type.RunEndsField, WithDataType(type.ValuesField, valuesResult.DataType));

                Result = new ArrayData(
                    resultType, _totalLength, 0, 0,
                    System.Array.Empty<ArrowBuffer>(),
                    new[] { runEndsResult, valuesResult });
            }

            private static int FindPhysicalStartInt16(ReadOnlySpan<short> runEnds, int logicalOffset)
            {
                // Smallest physical index p where runEnds[p] > logicalOffset
                int lo = 0, hi = runEnds.Length;
                while (lo < hi)
                {
                    int mid = lo + (hi - lo) / 2;
                    if (runEnds[mid] > logicalOffset) hi = mid; else lo = mid + 1;
                }
                return lo;
            }

            private static int FindPhysicalEndExclusiveInt16(ReadOnlySpan<short> runEnds, int logicalEnd, int physicalStart)
            {
                // Smallest physical index p (>= physicalStart) where runEnds[p] >= logicalEnd, then p+1
                int lo = physicalStart, hi = runEnds.Length;
                while (lo < hi)
                {
                    int mid = lo + (hi - lo) / 2;
                    if (runEnds[mid] >= logicalEnd) hi = mid; else lo = mid + 1;
                }
                return Math.Min(lo + 1, runEnds.Length);
            }

            private static int FindPhysicalStartInt32(ReadOnlySpan<int> runEnds, int logicalOffset)
            {
                int lo = 0, hi = runEnds.Length;
                while (lo < hi)
                {
                    int mid = lo + (hi - lo) / 2;
                    if (runEnds[mid] > logicalOffset) hi = mid; else lo = mid + 1;
                }
                return lo;
            }

            private static int FindPhysicalEndExclusiveInt32(ReadOnlySpan<int> runEnds, int logicalEnd, int physicalStart)
            {
                int lo = physicalStart, hi = runEnds.Length;
                while (lo < hi)
                {
                    int mid = lo + (hi - lo) / 2;
                    if (runEnds[mid] >= logicalEnd) hi = mid; else lo = mid + 1;
                }
                return Math.Min(lo + 1, runEnds.Length);
            }

            private static int FindPhysicalStartInt64(ReadOnlySpan<long> runEnds, int logicalOffset)
            {
                int lo = 0, hi = runEnds.Length;
                while (lo < hi)
                {
                    int mid = lo + (hi - lo) / 2;
                    if (runEnds[mid] > logicalOffset) hi = mid; else lo = mid + 1;
                }
                return lo;
            }

            private static int FindPhysicalEndExclusiveInt64(ReadOnlySpan<long> runEnds, int logicalEnd, int physicalStart)
            {
                int lo = physicalStart, hi = runEnds.Length;
                while (lo < hi)
                {
                    int mid = lo + (hi - lo) / 2;
                    if (runEnds[mid] >= logicalEnd) hi = mid; else lo = mid + 1;
                }
                return Math.Min(lo + 1, runEnds.Length);
            }

            public void Visit(IArrowType type)
            {
                throw new NotImplementedException($"Concatenation for {type.Name} is not supported yet.");
            }

            private void CheckData(IArrowType type, int expectedBufferCount)
            {
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    arrayData.EnsureDataType(type.TypeId);
                    arrayData.EnsureBufferCount(expectedBufferCount);
                }
            }

            private void CheckDataVariadicCount(IArrowType type, int expectedBufferCount)
            {
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    arrayData.EnsureDataType(type.TypeId);
                    arrayData.EnsureVariadicBufferCount(expectedBufferCount);
                }
            }

            private FixedWidthType CheckAndResolveFixedWidthType(FixedWidthType type)
            {
                switch (type)
                {
                    case Decimal32Type d:
                        return CheckDecimalCompatibility<Decimal32Type>(d, d.Precision, d.Scale,
                            (other) => ((Decimal32Type)other).Precision,
                            (other) => ((Decimal32Type)other).Scale,
                            (p, s) => new Decimal32Type(p, s));
                    case Decimal64Type d:
                        return CheckDecimalCompatibility<Decimal64Type>(d, d.Precision, d.Scale,
                            (other) => ((Decimal64Type)other).Precision,
                            (other) => ((Decimal64Type)other).Scale,
                            (p, s) => new Decimal64Type(p, s));
                    case Decimal128Type d:
                        return CheckDecimalCompatibility<Decimal128Type>(d, d.Precision, d.Scale,
                            (other) => ((Decimal128Type)other).Precision,
                            (other) => ((Decimal128Type)other).Scale,
                            (p, s) => new Decimal128Type(p, s));
                    case Decimal256Type d:
                        return CheckDecimalCompatibility<Decimal256Type>(d, d.Precision, d.Scale,
                            (other) => ((Decimal256Type)other).Precision,
                            (other) => ((Decimal256Type)other).Scale,
                            (p, s) => new Decimal256Type(p, s));
                    case TimestampType ts:
                        CheckTimestampCompatibility(ts);
                        return type;
                    case TimeBasedType tb:
                        CheckTimeUnitCompatibility(tb);
                        return type;
                    case IntervalType iv:
                        CheckIntervalCompatibility(iv);
                        return type;
                    case FixedSizeBinaryType fsb:
                        CheckFixedSizeBinaryCompatibility(fsb);
                        return type;
                    default:
                        return type;
                }
            }

            private T CheckDecimalCompatibility<T>(T firstType, int firstPrecision, int firstScale,
                Func<IArrowType, int> getPrecision, Func<IArrowType, int> getScale,
                Func<int, int, T> factory) where T : FixedSizeBinaryType
            {
                int maxPrecision = firstPrecision;

                for (int i = 1; i < _arrayDataList.Count; i++)
                {
                    IArrowType otherType = _arrayDataList[i].DataType;
                    int otherScale = getScale(otherType);
                    if (otherScale != firstScale)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate {firstType.Name} arrays with different scales: {firstScale} vs {otherScale}");
                    }
                    maxPrecision = Math.Max(maxPrecision, getPrecision(otherType));
                }

                if (maxPrecision != firstPrecision)
                {
                    return factory(maxPrecision, firstScale);
                }
                return firstType;
            }

            private void CheckTimestampCompatibility(TimestampType firstType)
            {
                for (int i = 1; i < _arrayDataList.Count; i++)
                {
                    var otherType = (TimestampType)_arrayDataList[i].DataType;
                    if (otherType.Unit != firstType.Unit)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate Timestamp arrays with different time units: {firstType.Unit} vs {otherType.Unit}");
                    }
                    if (otherType.Timezone != firstType.Timezone)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate Timestamp arrays with different timezones: \"{firstType.Timezone}\" vs \"{otherType.Timezone}\"");
                    }
                }
            }

            private void CheckTimeUnitCompatibility(TimeBasedType firstType)
            {
                for (int i = 1; i < _arrayDataList.Count; i++)
                {
                    var otherType = (TimeBasedType)_arrayDataList[i].DataType;
                    if (otherType.Unit != firstType.Unit)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate {firstType.Name} arrays with different time units: {firstType.Unit} vs {otherType.Unit}");
                    }
                }
            }

            private void CheckIntervalCompatibility(IntervalType firstType)
            {
                for (int i = 1; i < _arrayDataList.Count; i++)
                {
                    var otherType = (IntervalType)_arrayDataList[i].DataType;
                    if (otherType.Unit != firstType.Unit)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate Interval arrays with different units: {firstType.Unit} vs {otherType.Unit}");
                    }
                }
            }

            private void CheckFixedSizeBinaryCompatibility(FixedSizeBinaryType firstType)
            {
                for (int i = 1; i < _arrayDataList.Count; i++)
                {
                    var otherType = (FixedSizeBinaryType)_arrayDataList[i].DataType;
                    if (otherType.ByteWidth != firstType.ByteWidth)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate FixedSizeBinary arrays with different byte widths: {firstType.ByteWidth} vs {otherType.ByteWidth}");
                    }
                }
            }

            private void CheckFixedSizeListCompatibility(FixedSizeListType firstType)
            {
                for (int i = 1; i < _arrayDataList.Count; i++)
                {
                    var otherType = (FixedSizeListType)_arrayDataList[i].DataType;
                    if (otherType.ListSize != firstType.ListSize)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate FixedSizeList arrays with different list sizes: {firstType.ListSize} vs {otherType.ListSize}");
                    }
                }
            }

            private void CheckListChildCompatibility(NestedType firstType)
            {
                bool firstNullable = firstType.Fields[0].IsNullable;
                for (int i = 0; i < _arrayDataList.Count; i++)
                {
                    ArrayData arrayData = _arrayDataList[i];
                    if (arrayData.Children == null || arrayData.Children.Length == 0 || arrayData.Children[0] == null)
                    {
                        throw new InvalidOperationException("Nested array data must contain child data.");
                    }

                    if (i > 0)
                    {
                        bool otherNullable = ((NestedType)arrayData.DataType).Fields[0].IsNullable;
                        if (otherNullable != firstNullable)
                        {
                            throw new ArgumentException(
                                $"Cannot concatenate {firstType.Name} arrays with different item nullability: {FormatNullability(firstNullable)} vs {FormatNullability(otherNullable)}");
                        }
                    }
                }
            }

            private void CheckStructCompatibility(StructType firstType)
            {
                for (int i = 1; i < _arrayDataList.Count; i++)
                {
                    var otherType = (StructType)_arrayDataList[i].DataType;
                    CheckFieldsCompatibility("Struct", firstType.Fields, otherType.Fields);
                }
            }

            private void CheckUnionCompatibility(UnionType firstType)
            {
                for (int i = 1; i < _arrayDataList.Count; i++)
                {
                    var otherType = (UnionType)_arrayDataList[i].DataType;
                    if (otherType.Mode != firstType.Mode)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate Union arrays with different modes: {firstType.Mode} vs {otherType.Mode}");
                    }

                    CheckFieldsCompatibility("Union", firstType.Fields, otherType.Fields);

                    if (otherType.TypeIds.Length != firstType.TypeIds.Length)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate Union arrays with different type id counts: {firstType.TypeIds.Length} vs {otherType.TypeIds.Length}");
                    }

                    for (int t = 0; t < firstType.TypeIds.Length; t++)
                    {
                        if (otherType.TypeIds[t] != firstType.TypeIds[t])
                        {
                            throw new ArgumentException(
                                $"Cannot concatenate Union arrays with different type ids: index {t}: {firstType.TypeIds[t]} vs {otherType.TypeIds[t]}");
                        }
                    }
                }
            }

            private void CheckMapCompatibility(MapType firstType)
            {
                for (int i = 0; i < _arrayDataList.Count; i++)
                {
                    ArrayData arrayData = _arrayDataList[i];
                    if (arrayData.Children == null || arrayData.Children.Length == 0 || arrayData.Children[0] == null)
                    {
                        throw new InvalidOperationException("Nested array data must contain child data.");
                    }

                    ArrayData entries = arrayData.Children[0];
                    entries.EnsureDataType(ArrowTypeId.Struct);
                    entries.EnsureBufferCount(1);

                    var entriesType = (StructType)entries.DataType;
                    if (entriesType.Fields.Count != 2 || entries.Children == null || entries.Children.Length != 2)
                    {
                        throw new ArgumentException(
                            $"Map entries struct must have 2 fields, but got {entriesType.Fields.Count}.");
                    }

                    if (i > 0)
                    {
                        var otherType = (MapType)arrayData.DataType;
                        if (otherType.Fields[0].IsNullable != firstType.Fields[0].IsNullable)
                        {
                            throw new ArgumentException(
                                $"Cannot concatenate map arrays with different entries nullability: {FormatNullability(firstType.Fields[0].IsNullable)} vs {FormatNullability(otherType.Fields[0].IsNullable)}");
                        }
                        if (otherType.KeyField.IsNullable != firstType.KeyField.IsNullable)
                        {
                            throw new ArgumentException(
                                $"Cannot concatenate map arrays with different key nullability: {FormatNullability(firstType.KeyField.IsNullable)} vs {FormatNullability(otherType.KeyField.IsNullable)}");
                        }
                        if (otherType.ValueField.IsNullable != firstType.ValueField.IsNullable)
                        {
                            throw new ArgumentException(
                                $"Cannot concatenate map arrays with different value nullability: {FormatNullability(firstType.ValueField.IsNullable)} vs {FormatNullability(otherType.ValueField.IsNullable)}");
                        }
                    }
                }
            }

            private static void CheckFieldsCompatibility(string typeName, IReadOnlyList<Field> firstFields, IReadOnlyList<Field> otherFields)
            {
                if (otherFields.Count != firstFields.Count)
                {
                    throw new ArgumentException(
                        $"Cannot concatenate {typeName} arrays with different field counts: {firstFields.Count} vs {otherFields.Count}");
                }

                for (int f = 0; f < firstFields.Count; f++)
                {
                    Field firstField = firstFields[f];
                    Field otherField = otherFields[f];
                    if (otherField.Name != firstField.Name)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate {typeName} arrays with different field names: field {f}: {firstField.Name} vs {otherField.Name}");
                    }
                    if (otherField.IsNullable != firstField.IsNullable)
                    {
                        throw new ArgumentException(
                            $"Cannot concatenate {typeName} arrays with different field nullability: field {f}: {FormatNullability(firstField.IsNullable)} vs {FormatNullability(otherField.IsNullable)}");
                    }
                }
            }

            private static string FormatNullability(bool isNullable) => isNullable ? "nullable" : "non-nullable";

            private static Field WithDataType(Field field, IArrowType dataType) =>
                ReferenceEquals(field.DataType, dataType)
                    ? field
                    : new Field(field.Name, dataType, field.IsNullable, field.Metadata, copyCollections: false);

            private static Field[] ResolveFields(IReadOnlyList<Field> fields, IReadOnlyList<ArrayData> children)
            {
                for (int i = 0; i < fields.Count; i++)
                {
                    if (!ReferenceEquals(children[i].DataType, fields[i].DataType))
                    {
                        var updated = new Field[fields.Count];
                        for (int j = 0; j < fields.Count; j++)
                        {
                            updated[j] = WithDataType(fields[j], children[j].DataType);
                        }
                        return updated;
                    }
                }

                return null;
            }

            private void ConcatenateVariableBinaryArrayData(IArrowType type)
            {
                CheckData(type, 3);
                ArrowBuffer validityBuffer = ConcatenateValidityBuffer();
                ArrowBuffer offsetBuffer = ConcatenateOffsetBuffer();
                ArrowBuffer valueBuffer = ConcatenateVariableBinaryValueBuffer();

                Result = new ArrayData(type, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { validityBuffer, offsetBuffer, valueBuffer });
            }

            private void ConcatenateBinaryViewArrayData(IArrowType type)
            {
                CheckDataVariadicCount(type, 2);
                ArrowBuffer validityBuffer = ConcatenateValidityBuffer();
                ArrowBuffer viewBuffer = ConcatenateViewBuffer(out int variadicBufferCount);
                ArrowBuffer[] buffers = new ArrowBuffer[2 + variadicBufferCount];
                buffers[0] = validityBuffer;
                buffers[1] = viewBuffer;
                int index = 2;
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    // Must skip the same inputs as ConcatenateViewBuffer so buffer indices line up.
                    if (arrayData.Length == 0)
                    {
                        continue;
                    }

                    // The result shares the inputs' data buffers, so it needs its own references to them.
                    for (int i = 2; i < arrayData.Buffers.Length; i++)
                    {
                        buffers[index++] = Track(arrayData.Buffers[i].Retain());
                    }
                }

                Result = new ArrayData(type, _totalLength, _totalNullCount, 0, buffers);
            }

            private void ConcatenateLists(ListType type)
            {
                CheckData(type, 2);
                CheckListChildCompatibility(type);

                ArrayData combinedChild = Track(Concatenate(SliceListChildren(), _allocator));
                ArrowBuffer validityBuffer = ArrowBuffer.Empty;
                ArrowBuffer offsetBuffer;
                try
                {
                    validityBuffer = ConcatenateValidityBuffer();
                    offsetBuffer = ConcatenateOffsetBuffer();
                }
                catch
                {
                    validityBuffer.Dispose();
                    combinedChild.Dispose();
                    throw;
                }

                ListType resultType = ReferenceEquals(combinedChild.DataType, type.ValueDataType)
                    ? type
                    : new ListType(WithDataType(type.ValueField, combinedChild.DataType));

                Result = new ArrayData(resultType, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { validityBuffer, offsetBuffer }, new[] { combinedChild });
            }

            private List<ArrayData> SliceListChildren()
            {
                var children = new List<ArrayData>(_arrayDataList.Count);
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    var child = arrayData.Children[0];
                    if (arrayData.Length == 0)
                    {
                        children.Add(child.Slice(0, 0));
                        continue;
                    }

                    ReadOnlySpan<int> offsets = arrayData.Buffers[1].Span.CastTo<int>().Slice(arrayData.Offset, arrayData.Length + 1);
                    var firstOffset = offsets[0];
                    var lastOffset = offsets[arrayData.Length];
                    if (firstOffset != 0 || lastOffset != child.Length)
                    {
                        child = child.Slice(firstOffset, lastOffset - firstOffset);
                    }

                    children.Add(child);
                }

                return children;
            }

            private List<ArrayData> ConcatenateFieldChildren(int fieldCount, Func<int, List<ArrayData>> selectChildren)
            {
                var children = new List<ArrayData>(fieldCount);
                try
                {
                    for (int i = 0; i < fieldCount; i++)
                    {
                        children.Add(Track(Concatenate(selectChildren(i), _allocator)));
                    }
                }
                catch
                {
                    DisposeAll(children);
                    throw;
                }

                return children;
            }

            private static void DisposeAll(List<ArrayData> list)
            {
                foreach (ArrayData item in list)
                {
                    item.Dispose();
                }
            }

            private void ConcatenateLargeVariableBinaryArrayData(IArrowType type)
            {
                CheckData(type, 3);
                ArrowBuffer validityBuffer = ConcatenateValidityBuffer();
                ArrowBuffer offsetBuffer = ConcatenateLargeOffsetBuffer();
                ArrowBuffer valueBuffer = ConcatenateLargeVariableBinaryValueBuffer();

                Result = new ArrayData(type, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { validityBuffer, offsetBuffer, valueBuffer });
            }

            private void ConcatenateLargeLists(LargeListType type)
            {
                CheckData(type, 2);
                CheckListChildCompatibility(type);

                var children = new List<ArrayData>(_arrayDataList.Count);
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    var child = arrayData.Children[0];
                    if (arrayData.Length == 0)
                    {
                        children.Add(child.Slice(0, 0));
                        continue;
                    }

                    ReadOnlySpan<long> offsets = arrayData.Buffers[1].Span.CastTo<long>().Slice(arrayData.Offset, arrayData.Length + 1);
                    var firstOffset = offsets[0];
                    var lastOffset = offsets[arrayData.Length];
                    if (firstOffset != 0 || lastOffset != child.Length)
                    {
                        child = child.Slice(checked((int)firstOffset), checked((int)(lastOffset - firstOffset)));
                    }

                    children.Add(child);
                }

                ArrayData combinedChild = Track(Concatenate(children, _allocator));
                ArrowBuffer validityBuffer = ArrowBuffer.Empty;
                ArrowBuffer offsetBuffer;
                try
                {
                    validityBuffer = ConcatenateValidityBuffer();
                    offsetBuffer = ConcatenateLargeOffsetBuffer();
                }
                catch
                {
                    validityBuffer.Dispose();
                    combinedChild.Dispose();
                    throw;
                }

                LargeListType resultType = ReferenceEquals(combinedChild.DataType, type.ValueDataType)
                    ? type
                    : new LargeListType(WithDataType(type.ValueField, combinedChild.DataType));

                Result = new ArrayData(resultType, _totalLength, _totalNullCount, 0, new ArrowBuffer[] { validityBuffer, offsetBuffer }, new[] { combinedChild });
            }

            private IMemoryOwner<byte> AllocateBuffer(int byteLength, out Span<byte> destination)
            {
                // Buffers are padded to a multiple of 64 bytes, like those built by ArrowBuffer.Builder
                int paddedLength = checked((int)BitUtility.RoundUpToMultipleOf64(byteLength));
                IMemoryOwner<byte> owner = (_allocator ?? MemoryAllocator.Default.Value).Allocate(paddedLength);
                destination = owner.Memory.Span.Slice(0, byteLength);
                return owner;
            }

            private IMemoryOwner<byte> AllocateBitmap(out Span<byte> destination) =>
                AllocateBitmap(_totalLength, out destination);

            private IMemoryOwner<byte> AllocateBitmap(int bitLength, out Span<byte> destination)
            {
                IMemoryOwner<byte> owner = AllocateBuffer(BitUtility.ByteCount(bitLength), out destination);
                if (destination.Length > 0)
                {
                    // Bits are copied one range at a time, which leaves the bits past the end untouched
                    destination[destination.Length - 1] = 0;
                }

                return owner;
            }

            private ArrowBuffer BuildBuffer(IMemoryOwner<byte> owner, int byteLength)
            {
                // Allocators don't have to return zeroed memory, and may return more than was requested,
                // so clear everything past the written bytes explicitly
                owner.Memory.Span.Slice(byteLength).Clear();
                return Track(new ArrowBuffer(owner, (_allocator ?? MemoryAllocator.Default.Value).Lifetime));
            }

            private ArrowBuffer ConcatenateLargeOffsetBuffer()
            {
                int byteLength = checked((_totalLength + 1) * sizeof(long));
                IMemoryOwner<byte> owner = AllocateBuffer(byteLength, out Span<byte> bytes);
                try
                {
                    Span<long> destination = bytes.CastTo<long>();
                    int position = 0;
                    long baseOffset = 0;

                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        if (arrayData.Length == 0)
                        {
                            continue;
                        }

                        ReadOnlySpan<long> span = arrayData.Buffers[1].Span.CastTo<long>().Slice(arrayData.Offset, arrayData.Length + 1);
                        var firstOffset = span[0];

                        for (int i = 0; i < arrayData.Length; i++)
                        {
                            destination[position++] = baseOffset + span[i] - firstOffset;
                        }

                        baseOffset += span[arrayData.Length] - firstOffset;
                    }

                    destination[position] = baseOffset;
                }
                catch
                {
                    owner.Dispose();
                    throw;
                }

                return BuildBuffer(owner, byteLength);
            }

            private ArrowBuffer ConcatenateLargeVariableBinaryValueBuffer()
            {
                int byteLength = 0;
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    if (arrayData.Length == 0)
                    {
                        continue;
                    }

                    var offsets = arrayData.Buffers[1].Span.CastTo<long>().Slice(arrayData.Offset, arrayData.Length + 1);
                    byteLength = checked(byteLength + (int)(offsets[arrayData.Length] - offsets[0]));
                }

                IMemoryOwner<byte> owner = AllocateBuffer(byteLength, out Span<byte> destination);
                try
                {
                    int position = 0;
                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        if (arrayData.Length == 0)
                        {
                            continue;
                        }

                        var offsets = arrayData.Buffers[1].Span.CastTo<long>().Slice(arrayData.Offset, arrayData.Length + 1);
                        var firstOffset = checked((int)offsets[0]);
                        var lastOffset = checked((int)offsets[arrayData.Length]);
                        int length = lastOffset - firstOffset;
                        arrayData.Buffers[2].Span.Slice(firstOffset, length).CopyTo(destination.Slice(position, length));
                        position += length;
                    }
                }
                catch
                {
                    owner.Dispose();
                    throw;
                }

                return BuildBuffer(owner, byteLength);
            }

            private ArrowBuffer ConcatenateValidityBuffer() =>
                ConcatenateValidityBuffer(_arrayDataList, _totalLength, _totalNullCount);

            private ArrowBuffer ConcatenateValidityBuffer(IReadOnlyList<ArrayData> arrayDataList, int totalLength, int totalNullCount)
            {
                if (totalNullCount == 0)
                {
                    return ArrowBuffer.Empty;
                }

                IMemoryOwner<byte> owner = AllocateBitmap(totalLength, out Span<byte> destination);
                try
                {
                    int position = 0;
                    foreach (ArrayData arrayData in arrayDataList)
                    {
                        int length = arrayData.Length;
                        int offset = arrayData.Offset;
                        ReadOnlySpan<byte> span = arrayData.Buffers[0].Span;

                        if (length > 0 && span.Length == 0)
                        {
                            if (arrayData.NullCount == 0)
                            {
                                BitUtility.SetBits(destination, position, length, true);
                            }
                            else if (arrayData.NullCount == length)
                            {
                                BitUtility.SetBits(destination, position, length, false);
                            }
                            else
                            {
                                throw new Exception("Array has no validity buffer and null count != 0 or length");
                            }
                        }
                        else
                        {
                            BitUtility.CopyBits(span, offset, destination, position, length);
                        }

                        position += length;
                    }
                }
                catch
                {
                    owner.Dispose();
                    throw;
                }

                return BuildBuffer(owner, destination.Length);
            }

            private ArrowBuffer ConcatenateBitmapBuffer(int bufferIndex)
            {
                IMemoryOwner<byte> owner = AllocateBitmap(out Span<byte> destination);
                try
                {
                    int position = 0;
                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        BitUtility.CopyBits(arrayData.Buffers[bufferIndex].Span, arrayData.Offset, destination, position, arrayData.Length);
                        position += arrayData.Length;
                    }
                }
                catch
                {
                    owner.Dispose();
                    throw;
                }

                return BuildBuffer(owner, destination.Length);
            }

            private ArrowBuffer ConcatenateFixedWidthTypeValueBuffer(int bufferIndex, FixedWidthType type)
            {
                int typeByteWidth = type.BitWidth / 8;
                int byteLength = checked(_totalLength * typeByteWidth);
                IMemoryOwner<byte> owner = AllocateBuffer(byteLength, out Span<byte> destination);
                try
                {
                    int position = 0;
                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        if (arrayData.Length == 0)
                        {
                            continue;
                        }

                        int length = arrayData.Length * typeByteWidth;
                        int offset = arrayData.Offset * typeByteWidth;

                        arrayData.Buffers[bufferIndex].Span.Slice(offset, length).CopyTo(destination.Slice(position, length));
                        position += length;
                    }
                }
                catch
                {
                    owner.Dispose();
                    throw;
                }

                return BuildBuffer(owner, byteLength);
            }

            private ArrowBuffer ConcatenateVariableBinaryValueBuffer()
            {
                int byteLength = 0;
                foreach (ArrayData arrayData in _arrayDataList)
                {
                    if (arrayData.Length == 0)
                    {
                        continue;
                    }

                    var offsets = arrayData.Buffers[1].Span.CastTo<int>().Slice(arrayData.Offset, arrayData.Length + 1);
                    byteLength = checked(byteLength + (offsets[arrayData.Length] - offsets[0]));
                }

                IMemoryOwner<byte> owner = AllocateBuffer(byteLength, out Span<byte> destination);
                try
                {
                    int position = 0;
                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        if (arrayData.Length == 0)
                        {
                            continue;
                        }

                        var offsets = arrayData.Buffers[1].Span.CastTo<int>().Slice(arrayData.Offset, arrayData.Length + 1);
                        var firstOffset = offsets[0];
                        var lastOffset = offsets[arrayData.Length];
                        int length = lastOffset - firstOffset;
                        arrayData.Buffers[2].Span.Slice(firstOffset, length).CopyTo(destination.Slice(position, length));
                        position += length;
                    }
                }
                catch
                {
                    owner.Dispose();
                    throw;
                }

                return BuildBuffer(owner, byteLength);
            }

            private ArrowBuffer ConcatenateOffsetBuffer()
            {
                int byteLength = checked((_totalLength + 1) * sizeof(int));
                IMemoryOwner<byte> owner = AllocateBuffer(byteLength, out Span<byte> bytes);
                try
                {
                    Span<int> destination = bytes.CastTo<int>();
                    int position = 0;
                    int baseOffset = 0;

                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        if (arrayData.Length == 0)
                        {
                            continue;
                        }

                        ReadOnlySpan<int> span = arrayData.Buffers[1].Span.CastTo<int>().Slice(arrayData.Offset, arrayData.Length + 1);
                        // First offset may be non-zero for sliced arrays
                        var firstOffset = span[0];

                        for (int i = 0; i < arrayData.Length; i++)
                        {
                            destination[position++] = baseOffset + span[i] - firstOffset;
                        }

                        baseOffset += span[arrayData.Length] - firstOffset;
                    }

                    destination[position] = baseOffset;
                }
                catch
                {
                    owner.Dispose();
                    throw;
                }

                return BuildBuffer(owner, byteLength);
            }

            private ArrowBuffer ConcatenateViewBuffer(out int variadicBufferCount)
            {
                int byteLength = checked(_totalLength * Unsafe.SizeOf<BinaryView>());
                IMemoryOwner<byte> owner = AllocateBuffer(byteLength, out Span<byte> bytes);
                variadicBufferCount = 0;
                try
                {
                    Span<BinaryView> destination = bytes.CastTo<BinaryView>();
                    int position = 0;

                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        if (arrayData.Length == 0)
                        {
                            continue;
                        }

                        ReadOnlySpan<BinaryView> span = arrayData.Buffers[1].Span.CastTo<BinaryView>().Slice(arrayData.Offset, arrayData.Length);
                        if (variadicBufferCount == 0)
                        {
                            // Buffer indices only need adjusting after the first data buffers
                            span.CopyTo(destination.Slice(position));
                        }
                        else
                        {
                            for (int i = 0; i < span.Length; i++)
                            {
                                BinaryView view = span[i];
                                destination[position + i] = view.Length > BinaryView.MaxInlineLength
                                    ? view.AdjustBufferIndex(variadicBufferCount)
                                    : view;
                            }
                        }

                        position += span.Length;
                        variadicBufferCount += (arrayData.Buffers.Length - 2);
                    }
                }
                catch
                {
                    owner.Dispose();
                    throw;
                }

                return BuildBuffer(owner, byteLength);
            }

            private ArrowBuffer ConcatenateUnionTypeBuffer()
            {
                IMemoryOwner<byte> owner = AllocateBuffer(_totalLength, out Span<byte> destination);
                try
                {
                    int position = 0;
                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        if (arrayData.Length == 0)
                        {
                            continue;
                        }

                        arrayData.Buffers[0].Span.Slice(arrayData.Offset, arrayData.Length).CopyTo(destination.Slice(position));
                        position += arrayData.Length;
                    }
                }
                catch
                {
                    owner.Dispose();
                    throw;
                }

                return BuildBuffer(owner, _totalLength);
            }

            private ArrowBuffer ConcatenateUnionOffsetBuffer()
            {
                int byteLength = checked(_totalLength * sizeof(int));
                IMemoryOwner<byte> owner = AllocateBuffer(byteLength, out Span<byte> bytes);
                try
                {
                    Span<int> destination = bytes.CastTo<int>();
                    int position = 0;
                    var typeCount = _arrayDataList.Count > 0 ? _arrayDataList[0].Children.Length : 0;
                    var baseOffsets = new int[typeCount];

                    foreach (ArrayData arrayData in _arrayDataList)
                    {
                        if (arrayData.Length == 0)
                        {
                            continue;
                        }

                        ReadOnlySpan<byte> typeSpan = arrayData.Buffers[0].Span.Slice(arrayData.Offset, arrayData.Length);
                        ReadOnlySpan<int> offsetSpan = arrayData.Buffers[1].Span.CastTo<int>().Slice(arrayData.Offset, arrayData.Length);
                        for (int i = 0; i < arrayData.Length; ++i)
                        {
                            var typeId = typeSpan[i];
                            destination[position++] = checked(baseOffsets[typeId] + offsetSpan[i]);
                        }

                        for (int i = 0; i < typeCount; ++i)
                        {
                            checked
                            {
                                baseOffsets[i] += arrayData.Children[i].Length;
                            }
                        }
                    }
                }
                catch
                {
                    owner.Dispose();
                    throw;
                }

                return BuildBuffer(owner, byteLength);
            }

            private List<ArrayData> SelectChildren(int index)
            {
                var children = new List<ArrayData>(_arrayDataList.Count);

                foreach (ArrayData arrayData in _arrayDataList)
                {
                    ArrayData child = arrayData.Children[index];
                    children.Add(arrayData.Length == 0 ? child.Slice(0, 0) : child);
                }

                return children;
            }

            private List<ArrayData> SelectSlicedChildren(int index)
            {
                var children = new List<ArrayData>(_arrayDataList.Count);

                foreach (ArrayData arrayData in _arrayDataList)
                {
                    children.Add(SliceChild(arrayData, index));
                }

                return children;
            }

            private static ArrayData SliceChild(ArrayData arrayData, int index)
            {
                ArrayData child = arrayData.Children[index];
                if (arrayData.Length == 0)
                {
                    return child.Slice(0, 0);
                }

                if (arrayData.Offset != 0 || child.Length != arrayData.Length)
                {
                    return child.Slice(arrayData.Offset, arrayData.Length);
                }

                return child;
            }
        }
    }
}
