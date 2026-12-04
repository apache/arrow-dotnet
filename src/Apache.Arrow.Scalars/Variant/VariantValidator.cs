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
using System.IO;
using System.Runtime.CompilerServices;

namespace Apache.Arrow.Scalars.Variant
{
    /// <summary>
    /// Structural checks a variant value must pass before code walks all of it recursively.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Code that visits every nested value (materializing, copying, collecting field names or
    /// writing JSON) relies on two properties that the encoding does not enforce by itself:
    /// </para>
    /// <list type="bullet">
    /// <item>Nesting is bounded, so the recursion cannot exhaust the stack.</item>
    /// <item>
    /// The values of an object's fields lie inside the object and do not overlap, so every
    /// nested value has its own bytes and the walk does work proportional to the size of the
    /// value. The spec lets field values appear in any order, so offsets need not increase,
    /// but two fields must not share bytes.
    /// </item>
    /// </list>
    /// <para>
    /// Validation recurses only after checking the depth, so it is itself bounded. It checks
    /// that every primitive fits in the space it is given, but not its contents or field IDs;
    /// readers check those when they are accessed.
    /// </para>
    /// </remarks>
    internal static class VariantValidator
    {
        /// <summary>
        /// The default maximum number of nested objects and arrays. The variant spec sets no
        /// limit. This allows four times the nesting <c>System.Text.Json</c> reads by default
        /// while staying far below the depth at which recursion overflows a small thread stack.
        /// </summary>
        internal const int DefaultMaxDepth = 128;

        /// <summary>
        /// The size of the value each header byte starts, for short strings and primitives of
        /// fixed size, or zero for the rest.
        /// </summary>
        private static readonly byte[] s_fixedSizes = BuildFixedSizes();

        private static byte[] BuildFixedSizes()
        {
            byte[] sizes = new byte[256];
            byte[] headerByte = new byte[1];
            for (int header = 0; header < 256; header++)
            {
                switch (VariantEncodingHelper.GetBasicType((byte)header))
                {
                    case VariantBasicType.ShortString:
                        sizes[header] = (byte)(1 + VariantEncodingHelper.GetShortStringLength((byte)header));
                        break;

                    case VariantBasicType.Primitive:
                        VariantPrimitiveType type = VariantEncodingHelper.GetPrimitiveType((byte)header);
                        if (type <= VariantPrimitiveType.Uuid &&
                            type != VariantPrimitiveType.Binary &&
                            type != VariantPrimitiveType.String)
                        {
                            headerByte[0] = (byte)header;
                            sizes[header] = (byte)PrimitiveSize(headerByte);
                        }
                        break;
                }
            }

            return sizes;
        }

        /// <summary>
        /// Validates <paramref name="value"/> with the default maximum depth.
        /// </summary>
        /// <exception cref="InvalidDataException">The value fails validation.</exception>
        internal static void Validate(ReadOnlySpan<byte> value) => Validate(value, DefaultMaxDepth);

        /// <summary>
        /// Validates <paramref name="value"/>, allowing at most <paramref name="maxDepth"/>
        /// nested objects and arrays.
        /// </summary>
        /// <exception cref="InvalidDataException">The value fails validation.</exception>
        internal static void Validate(ReadOnlySpan<byte> value, int maxDepth)
        {
            if (maxDepth < 1)
            {
                throw new ArgumentOutOfRangeException(nameof(maxDepth), maxDepth, "The maximum depth must be at least 1.");
            }

            ValidateValue(value, 0, maxDepth);
        }

        private static void ValidateValue(ReadOnlySpan<byte> value, int depth, int maxDepth)
        {
            if (value.IsEmpty)
            {
                throw Invalid("a value is empty");
            }

            switch (VariantEncodingHelper.GetBasicType(value[0]))
            {
                case VariantBasicType.Object:
                    CheckDepth(depth, maxDepth);
                    ValidateObject(value, depth, maxDepth);
                    break;

                case VariantBasicType.Array:
                    CheckDepth(depth, maxDepth);
                    ValidateArray(value, depth, maxDepth);
                    break;

                default:
                    ValueSize(value);
                    break;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool IsContainer(byte header) =>
            VariantEncodingHelper.GetBasicType(header) is VariantBasicType.Object or VariantBasicType.Array;

        private static void CheckDepth(int depth, int maxDepth)
        {
            if (depth >= maxDepth)
            {
                throw new InvalidDataException(
                    $"Invalid variant value: objects and arrays are nested more than {maxDepth} deep.");
            }
        }

        private static void ValidateObject(ReadOnlySpan<byte> value, int depth, int maxDepth)
        {
            ObjectLayout layout = ReadObjectLayout(value);
            ReadOnlySpan<byte> data = value.Slice(layout.ValuesStart, layout.DataLength);

            // Kept out of this method so that its buffers are not on the stack while we recurse.
            CheckFieldRanges(value, layout, data);

            for (int i = 0; i < layout.FieldCount; i++)
            {
                // CheckFieldRanges has verified that every value lies inside the object, and
                // a nested value's own header bounds what is validated within it.
                ReadOnlySpan<byte> field = data.Slice((int)layout.GetFieldOffset(value, i));
                if (IsContainer(field[0]))
                {
                    ValidateValue(field, depth + 1, maxDepth);
                }
            }
        }

        private const int StackRangeThreshold = 32;

        private static void CheckFieldRanges(ReadOnlySpan<byte> value, ObjectLayout layout, ReadOnlySpan<byte> data)
        {
            int count = layout.FieldCount;
            if (count == 0)
            {
                return;
            }

            long[] rented = null;
            Span<long> ranges = count <= StackRangeThreshold
                ? stackalloc long[StackRangeThreshold]
                : (rented = ArrayPool<long>.Shared.Rent(count));
            try
            {
                // Each range packs the value's start into the high half and its end into the low
                // half, so ordering ranges orders them by start. Both fit in 31 bits.
                bool ordered = true;
                long previous = 0;
                for (int i = 0; i < count; i++)
                {
                    int start = CheckedFieldOffset(value, layout, data, i);
                    long end = start + ValueSize(data.Slice(start));
                    long range = ((long)start << 32) | end;
                    ordered &= range > previous;
                    ranges[i] = previous = range;
                }

                if (!ordered)
                {
                    // The spec lets values appear in any order, and our own writer stores them in
                    // insertion order rather than field order, so this path is common.
                    if (rented != null)
                    {
                        Array.Sort(rented, 0, count);
                    }
                    else
                    {
                        InsertionSort(ranges.Slice(0, count));
                    }
                }

                for (int i = 1; i < count; i++)
                {
                    if ((int)(ranges[i] >> 32) < (int)ranges[i - 1])
                    {
                        throw Invalid("the values of two object fields overlap");
                    }
                }
            }
            finally
            {
                if (rented != null)
                {
                    ArrayPool<long>.Shared.Return(rented);
                }
            }
        }

        private static void InsertionSort(Span<long> items)
        {
            for (int i = 1; i < items.Length; i++)
            {
                long item = items[i];
                int j = i - 1;
                while (j >= 0 && items[j] > item)
                {
                    items[j + 1] = items[j];
                    j--;
                }
                items[j + 1] = item;
            }
        }

        private static int CheckedFieldOffset(ReadOnlySpan<byte> value, ObjectLayout layout, ReadOnlySpan<byte> data, int index)
        {
            long start = layout.GetFieldOffset(value, index);
            if (start >= data.Length)
            {
                throw Invalid($"object field {index} starts outside the object");
            }

            return (int)start;
        }

        private static void ValidateArray(ReadOnlySpan<byte> value, int depth, int maxDepth)
        {
            VariantEncodingHelper.ParseArrayHeader(value[0], out int offsetSize, out bool isLarge);
            int countSize = isLarge ? 4 : 1;
            RequireLength(value, 1 + countSize);
            long count = ReadUnsigned(value.Slice(1), countSize);

            long offsetsStart = 1 + countSize;
            if (IsBareEmptyContainer(value, count, offsetsStart))
            {
                return;
            }

            long valuesStart = offsetsStart + (count + 1) * offsetSize;
            RequireLength(value, valuesStart);

            long dataLength = value.Length - valuesStart;
            long previous = ReadUnsigned(value.Slice((int)offsetsStart), offsetSize);
            if (previous > dataLength)
            {
                throw Invalid("the first array offset is outside the array");
            }

            for (long i = 0; i < count; i++)
            {
                long end = ReadUnsigned(value.Slice((int)(offsetsStart + (i + 1) * offsetSize)), offsetSize);
                if (end <= previous || end > dataLength)
                {
                    throw end > dataLength ? Invalid($"array element {i} ends outside the array")
                        : end < previous ? Invalid($"array offsets are out of order at element {i}")
                        : Invalid($"array element {i} is empty");
                }

                ReadOnlySpan<byte> element = value.Slice((int)(valuesStart + previous), (int)(end - previous));

                // Arrays often hold many small primitives, so look their sizes up directly.
                int fixedSize = s_fixedSizes[element[0]];
                if (fixedSize == 0)
                {
                    ValidateValue(element, depth + 1, maxDepth);
                }
                else if (fixedSize > element.Length)
                {
                    throw Invalid("a value is truncated");
                }
                previous = end;
            }
        }

        /// <summary>
        /// Returns the number of bytes the value at the start of <paramref name="value"/>
        /// occupies, reading only its header.
        /// </summary>
        internal static long ValueSize(ReadOnlySpan<byte> value)
        {
            if (value.IsEmpty)
            {
                throw Invalid("a value is empty");
            }

            byte header = value[0];
            long size;
            switch (VariantEncodingHelper.GetBasicType(header))
            {
                case VariantBasicType.ShortString:
                    size = 1 + VariantEncodingHelper.GetShortStringLength(header);
                    break;

                case VariantBasicType.Object:
                    {
                        ObjectLayout layout = ReadObjectLayout(value);
                        size = (long)layout.ValuesStart + layout.DataLength;
                        break;
                    }

                case VariantBasicType.Array:
                    {
                        VariantEncodingHelper.ParseArrayHeader(header, out int offsetSize, out bool isLarge);
                        int countSize = isLarge ? 4 : 1;
                        RequireLength(value, 1 + countSize);
                        long count = ReadUnsigned(value.Slice(1), countSize);
                        long lastOffsetStart = 1 + countSize + count * offsetSize;
                        if (IsBareEmptyContainer(value, count, lastOffsetStart))
                        {
                            size = lastOffsetStart;
                            break;
                        }

                        RequireLength(value, lastOffsetStart + offsetSize);
                        size = lastOffsetStart + offsetSize + ReadUnsigned(value.Slice((int)lastOffsetStart), offsetSize);
                        break;
                    }

                default:
                    size = PrimitiveSize(value);
                    break;
            }

            RequireLength(value, size);
            return size;
        }

        private static long PrimitiveSize(ReadOnlySpan<byte> value)
        {
            VariantPrimitiveType type = VariantEncodingHelper.GetPrimitiveType(value[0]);
            switch (type)
            {
                case VariantPrimitiveType.NullType:
                case VariantPrimitiveType.BooleanTrue:
                case VariantPrimitiveType.BooleanFalse:
                    return 1;
                case VariantPrimitiveType.Int8:
                    return 2;
                case VariantPrimitiveType.Int16:
                    return 3;
                case VariantPrimitiveType.Int32:
                case VariantPrimitiveType.Date:
                case VariantPrimitiveType.Float:
                    return 5;
                case VariantPrimitiveType.Decimal4:
                    return 6;
                case VariantPrimitiveType.Int64:
                case VariantPrimitiveType.Double:
                case VariantPrimitiveType.Timestamp:
                case VariantPrimitiveType.TimestampNtz:
                case VariantPrimitiveType.TimeNtz:
                case VariantPrimitiveType.TimestampTzNanos:
                case VariantPrimitiveType.TimestampNtzNanos:
                    return 9;
                case VariantPrimitiveType.Decimal8:
                    return 10;
                case VariantPrimitiveType.Uuid:
                    return 17;
                case VariantPrimitiveType.Decimal16:
                    return 18;
                case VariantPrimitiveType.Binary:
                case VariantPrimitiveType.String:
                    RequireLength(value, 5);
                    return 5 + (long)BinaryPrimitives.ReadUInt32LittleEndian(value.Slice(1));
                default:
                    throw Invalid($"primitive type {(int)type} is not supported");
            }
        }

        private static ObjectLayout ReadObjectLayout(ReadOnlySpan<byte> value)
        {
            VariantEncodingHelper.ParseObjectHeader(value[0], out int fieldIdSize, out int offsetSize, out bool isLarge);
            int countSize = isLarge ? 4 : 1;
            RequireLength(value, 1 + countSize);
            long count = ReadUnsigned(value.Slice(1), countSize);

            long offsetsStart = 1 + countSize + count * fieldIdSize;
            if (IsBareEmptyContainer(value, count, offsetsStart))
            {
                return new ObjectLayout(0, offsetSize, (int)offsetsStart, (int)offsetsStart, 0);
            }

            long valuesStart = offsetsStart + (count + 1) * offsetSize;
            RequireLength(value, valuesStart);

            // The last offset is the length of the values.
            long dataLength = ReadUnsigned(value.Slice((int)(offsetsStart + count * offsetSize)), offsetSize);
            if (dataLength > value.Length - valuesStart)
            {
                throw Invalid("object values extend past the end of the value");
            }

            // RequireLength has bounded everything by value.Length, so these fit in an int.
            return new ObjectLayout((int)count, offsetSize, (int)offsetsStart, (int)valuesStart, (int)dataLength);
        }

        /// <summary>
        /// True for an empty object or array that ends without its single offset. The spec
        /// requires that offset and writers emit it, but the readers have always accepted the
        /// shorter form at the end of a value, so we keep accepting it there. Where another
        /// value follows, its first byte is read as the offset, as the spec says it should be.
        /// Part of an offset is not accepted.
        /// </summary>
        private static bool IsBareEmptyContainer(ReadOnlySpan<byte> value, long count, long offsetsStart) =>
            count == 0 && value.Length == offsetsStart;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static long ReadUnsigned(ReadOnlySpan<byte> span, int byteWidth)
        {
            return byteWidth == 4
                ? BinaryPrimitives.ReadUInt32LittleEndian(span)
                : VariantEncodingHelper.ReadLittleEndianInt(span, byteWidth);
        }

        private static void RequireLength(ReadOnlySpan<byte> value, long length)
        {
            if (length > value.Length)
            {
                throw Invalid("a value is truncated");
            }
        }

        private static InvalidDataException Invalid(string reason) =>
            new InvalidDataException($"Invalid variant value: {reason}.");

        private readonly struct ObjectLayout
        {
            public readonly int FieldCount;
            public readonly int OffsetSize;
            public readonly int OffsetsStart;
            public readonly int ValuesStart;
            public readonly int DataLength;

            public ObjectLayout(int fieldCount, int offsetSize, int offsetsStart, int valuesStart, int dataLength)
            {
                FieldCount = fieldCount;
                OffsetSize = offsetSize;
                OffsetsStart = offsetsStart;
                ValuesStart = valuesStart;
                DataLength = dataLength;
            }

            public long GetFieldOffset(ReadOnlySpan<byte> value, int index) =>
                ReadUnsigned(value.Slice(OffsetsStart + index * OffsetSize), OffsetSize);
        }
    }
}
