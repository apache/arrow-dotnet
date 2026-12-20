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
using System.Linq;
using Apache.Arrow.Arrays;
using Apache.Arrow.Scalars;
using Apache.Arrow.Types;
using Xunit;

namespace Apache.Arrow.Tests
{
    public class ArrowArrayConcatenatorTests
    {
        [Fact]
        public void TestStandardCases()
        {
            foreach ((List<IArrowArray> testTargetArrayList, IArrowArray expectedArray) in GenerateTestData())
            {
                IArrowArray actualArray = ArrowArrayConcatenator.Concatenate(testTargetArrayList);
                ArrowReaderVerifier.CompareArrays(expectedArray, actualArray);
            }
        }

        [Fact]
        public void TestConcatenateSlices()
        {
            foreach ((List<IArrowArray> testTargetArrayList, IArrowArray expectedArray) in GenerateTestData(slicedArrays: true))
            {
                IArrowArray actualArray = ArrowArrayConcatenator.Concatenate(testTargetArrayList);
                ArrowReaderVerifier.CompareArrays(expectedArray, actualArray, strictCompare: false);
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void TestUsesProvidedAllocator(bool slicedArrays)
        {
            // The allocator doesn't zero its memory, so this also checks that every byte of the result is written
            var allocator = new GarbageMemoryAllocator();
            foreach ((List<IArrowArray> testTargetArrayList, IArrowArray expectedArray) in GenerateTestData(slicedArrays))
            {
                long allocations = allocator.Statistics.Allocations;
                using (IArrowArray actualArray = ArrowArrayConcatenator.Concatenate(testTargetArrayList, allocator))
                {
                    ArrowReaderVerifier.CompareArrays(expectedArray, actualArray, strictCompare: !slicedArrays);
                    Assert.True(allocator.Statistics.Allocations > allocations, $"Concatenating {expectedArray.Data.DataType.Name} didn't use the allocator");
                }
            }

            Assert.Equal(0, allocator.Outstanding);
        }

        [Fact]
        public void TestPaddingIsZeroedWithAllocatorThatDoesNotZero()
        {
            var allocator = new GarbageMemoryAllocator(extraLength: 40);
            var first = new StringArray.Builder().Append("a").AppendNull().Append("bc").Build();
            var second = new StringArray.Builder().AppendNull().Append("def").Build();

            using var result = (StringArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { first, second }, allocator);

            // The allocator returns more memory than requested, and all of it is visible through the buffer
            Assert.True(result.ValueBuffer.Length >= 64 + 40);

            // Five slots use the low five bits of the validity bitmap; everything after that is padding
            ReadOnlySpan<byte> validity = result.NullBitmapBuffer.Span;
            Assert.Equal(0b10101, validity[0]);
            AssertAllZero(validity.Slice(1));
            AssertAllZero(result.ValueOffsetsBuffer.Span.Slice(6 * sizeof(int)));
            AssertAllZero(result.ValueBuffer.Span.Slice(6));
        }

        private static void AssertAllZero(ReadOnlySpan<byte> span)
        {
            for (int i = 0; i < span.Length; i++)
            {
                Assert.True(span[i] == 0, $"Expected padding byte {i} to be zero but it was {span[i]}");
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void TestConcatenateManyUnalignedBitmapSlices(bool useAllocator)
        {
            var random = new Random(1234);
            var inputs = new List<IArrowArray>();
            var expected = new List<bool?>();
            for (int i = 0; i < 40; i++)
            {
                int length = random.Next(0, 300);
                var builder = new BooleanArray.Builder();
                var values = new List<bool?>();
                for (int j = 0; j < length; j++)
                {
                    bool? value = random.Next(4) == 0 ? null : random.Next(2) == 0;
                    builder.NullableAppend(value);
                    values.Add(value);
                }

                BooleanArray array = builder.Build();
                int offset = length == 0 ? 0 : random.Next(0, length);
                int sliceLength = random.Next(0, length - offset + 1);
                inputs.Add(array.Slice(offset, sliceLength));
                expected.AddRange(values.GetRange(offset, sliceLength));
            }

            var allocator = useAllocator ? new GarbageMemoryAllocator(extraLength: 40) : null;
            using var result = (BooleanArray)ArrowArrayConcatenator.Concatenate(inputs, allocator);

            Assert.Equal(expected.Count, result.Length);
            Assert.Equal(expected.Count(v => v == null), result.NullCount);
            for (int i = 0; i < expected.Count; i++)
            {
                Assert.Equal(expected[i], result.GetValue(i));
            }
        }

        [Theory]
        [InlineData((long)int.MaxValue + 10, 1L)]
        [InlineData(2_000_000_000L, 2_000_000_000L)]
        public void TestLargeBinaryValuesTooLongThrowOverflow(long firstLength, long secondLength)
        {
            // The offsets claim more data than the value buffers hold, but the total length is computed
            // before anything is copied, so this checks overflow without allocating gigabytes.
            static ArrayData LargeBinaryData(long length)
            {
                var offsets = new ArrowBuffer.Builder<long>().Append(0).Append(length).Build();
                return new ArrayData(LargeBinaryType.Default, 1, 0, 0, new[] { ArrowBuffer.Empty, offsets, ArrowBuffer.Empty });
            }

            var allocator = new GarbageMemoryAllocator();
            Assert.Throws<OverflowException>(() =>
                ArrayDataConcatenator.Concatenate(new[] { LargeBinaryData(firstLength), LargeBinaryData(secondLength) }, allocator));
        }

        [Fact]
        public void TestNullOrEmpty()
        {
            Assert.Null(ArrowArrayConcatenator.Concatenate(null));
            Assert.Null(ArrowArrayConcatenator.Concatenate(new List<IArrowArray>()));
        }

        [Fact]
        public void TestSingleElement()
        {
            Int32Array array = new Int32Array.Builder().Append(1).Append(2).Build();
            IArrowArray actualArray = ArrowArrayConcatenator.Concatenate(new[] { array });
            ArrowReaderVerifier.CompareArrays(array, actualArray);
        }

        [Fact]
        public void TestConcatenateAllEmptyListArraysKeepsEmptyChild()
        {
            AssertConcatenateAllEmptyNestedArraysKeepsChild(
                new ListArray.Builder(Int32Type.Default).Build(),
                new ListArray.Builder(Int32Type.Default).Build());
        }

        [Fact]
        public void TestConcatenateAllEmptyLargeListArraysKeepsEmptyChild()
        {
            AssertConcatenateAllEmptyNestedArraysKeepsChild(
                new LargeListArray.Builder(Int32Type.Default).Build(),
                new LargeListArray.Builder(Int32Type.Default).Build());
        }

        [Fact]
        public void TestConcatenateAllEmptyListViewArraysKeepsEmptyChild()
        {
            AssertConcatenateAllEmptyNestedArraysKeepsChild(
                new ListViewArray.Builder(Int32Type.Default).Build(),
                new ListViewArray.Builder(Int32Type.Default).Build());
        }

        [Fact]
        public void TestConcatenateAllEmptyLargeListViewArraysKeepsEmptyChild()
        {
            AssertConcatenateAllEmptyNestedArraysKeepsChild(
                new LargeListViewArray.Builder(Int32Type.Default).Build(),
                new LargeListViewArray.Builder(Int32Type.Default).Build());
        }

        [Fact]
        public void TestConcatenateNullOnlyListViewArraysKeepsEmptyChild()
        {
            var first = new ListViewArray.Builder(Int32Type.Default).AppendNull().Build();
            var second = new ListViewArray.Builder(Int32Type.Default).AppendNull().Build();

            AssertConcatenateNullOnlyListViewArraysKeepsChild(first, second);
        }

        [Fact]
        public void TestConcatenateNullOnlyLargeListViewArraysKeepsEmptyChild()
        {
            var first = new LargeListViewArray.Builder(Int32Type.Default).AppendNull().Build();
            var second = new LargeListViewArray.Builder(Int32Type.Default).AppendNull().Build();

            AssertConcatenateNullOnlyListViewArraysKeepsChild(first, second);
        }

        [Fact]
        public void TestConcatenateSlicedNullOnlyListViewArraysNormalizesOffsets()
        {
            var builder = new ListViewArray.Builder(Int32Type.Default);
            var valueBuilder = (Int32Array.Builder)builder.ValueBuilder;
            builder.Append();
            valueBuilder.Append(42);
            builder.AppendNull();
            var sliced = ArrowArrayFactory.Slice(builder.Build(), 1, 1);

            var result = Assert.IsType<ListViewArray>(ArrowArrayConcatenator.Concatenate(new[] { sliced, sliced }));

            Assert.Equal(new[] { 0, 0 }, result.ValueOffsets.ToArray());
            Assert.Equal(new[] { 0, 0 }, result.Sizes.ToArray());
            Assert.Equal(0, result.Data.Children[0].Length);
        }

        [Fact]
        public void TestConcatenateSlicedNullOnlyLargeListViewArraysNormalizesOffsets()
        {
            var builder = new LargeListViewArray.Builder(Int32Type.Default);
            var valueBuilder = (Int32Array.Builder)builder.ValueBuilder;
            builder.Append();
            valueBuilder.Append(42);
            builder.AppendNull();
            var sliced = ArrowArrayFactory.Slice(builder.Build(), 1, 1);

            var result = Assert.IsType<LargeListViewArray>(ArrowArrayConcatenator.Concatenate(new[] { sliced, sliced }));

            Assert.Equal(new[] { 0L, 0L }, result.ValueOffsets.ToArray());
            Assert.Equal(new[] { 0L, 0L }, result.Sizes.ToArray());
            Assert.Equal(0, result.Data.Children[0].Length);
        }

        [Fact]
        public void TestConcatenateSlicedEmptyListViewArraysNormalizesOffsets()
        {
            var builder = new ListViewArray.Builder(Int32Type.Default);
            var valueBuilder = (Int32Array.Builder)builder.ValueBuilder;
            builder.Append();
            valueBuilder.Append(42);
            builder.Append();
            var sliced = ArrowArrayFactory.Slice(builder.Build(), 1, 1);

            var result = Assert.IsType<ListViewArray>(ArrowArrayConcatenator.Concatenate(new[] { sliced, sliced }));

            Assert.Equal(new[] { 0, 0 }, result.ValueOffsets.ToArray());
            Assert.Equal(new[] { 0, 0 }, result.Sizes.ToArray());
            Assert.Equal(0, result.NullCount);
            Assert.Equal(0, result.Data.Children[0].Length);
        }

        [Fact]
        public void TestConcatenateSlicedEmptyLargeListViewArraysNormalizesOffsets()
        {
            var builder = new LargeListViewArray.Builder(Int32Type.Default);
            var valueBuilder = (Int32Array.Builder)builder.ValueBuilder;
            builder.Append();
            valueBuilder.Append(42);
            builder.Append();
            var sliced = ArrowArrayFactory.Slice(builder.Build(), 1, 1);

            var result = Assert.IsType<LargeListViewArray>(ArrowArrayConcatenator.Concatenate(new[] { sliced, sliced }));

            Assert.Equal(new[] { 0L, 0L }, result.ValueOffsets.ToArray());
            Assert.Equal(new[] { 0L, 0L }, result.Sizes.ToArray());
            Assert.Equal(0, result.NullCount);
            Assert.Equal(0, result.Data.Children[0].Length);
        }

        [Fact]
        public void TestConcatenateListViewZeroSizeSliceAfterNonEmptyUsesBaseOffset()
        {
            var nonEmptyBuilder = new ListViewArray.Builder(Int32Type.Default);
            var nonEmptyValueBuilder = (Int32Array.Builder)nonEmptyBuilder.ValueBuilder;
            nonEmptyBuilder.Append();
            nonEmptyValueBuilder.Append(7);
            var nonEmpty = nonEmptyBuilder.Build();

            var emptyBuilder = new ListViewArray.Builder(Int32Type.Default);
            var emptyValueBuilder = (Int32Array.Builder)emptyBuilder.ValueBuilder;
            emptyBuilder.Append();
            emptyValueBuilder.Append(42);
            emptyBuilder.Append();
            var sliced = ArrowArrayFactory.Slice(emptyBuilder.Build(), 1, 1);

            var result = Assert.IsType<ListViewArray>(ArrowArrayConcatenator.Concatenate(new[] { nonEmpty, sliced, sliced }));

            Assert.Equal(new[] { 0, 1, 1 }, result.ValueOffsets.ToArray());
            Assert.Equal(new[] { 1, 0, 0 }, result.Sizes.ToArray());
            Assert.Equal(1, result.Data.Children[0].Length);
        }

        [Fact]
        public void TestConcatenateLargeListViewZeroSizeSliceAfterNonEmptyUsesBaseOffset()
        {
            var nonEmptyBuilder = new LargeListViewArray.Builder(Int32Type.Default);
            var nonEmptyValueBuilder = (Int32Array.Builder)nonEmptyBuilder.ValueBuilder;
            nonEmptyBuilder.Append();
            nonEmptyValueBuilder.Append(7);
            var nonEmpty = nonEmptyBuilder.Build();

            var emptyBuilder = new LargeListViewArray.Builder(Int32Type.Default);
            var emptyValueBuilder = (Int32Array.Builder)emptyBuilder.ValueBuilder;
            emptyBuilder.Append();
            emptyValueBuilder.Append(42);
            emptyBuilder.Append();
            var sliced = ArrowArrayFactory.Slice(emptyBuilder.Build(), 1, 1);

            var result = Assert.IsType<LargeListViewArray>(ArrowArrayConcatenator.Concatenate(new[] { nonEmpty, sliced, sliced }));

            Assert.Equal(new[] { 0L, 1L, 1L }, result.ValueOffsets.ToArray());
            Assert.Equal(new[] { 1L, 0L, 0L }, result.Sizes.ToArray());
            Assert.Equal(1, result.Data.Children[0].Length);
        }

        public static IEnumerable<object[]> VariableBinaryTypes()
        {
            yield return new object[] { StringType.Default };
            yield return new object[] { BinaryType.Default };
            yield return new object[] { LargeStringType.Default };
            yield return new object[] { LargeBinaryType.Default };
        }

        // A zero-length variable binary array may have an empty offsets buffer
        // (e.g. as written to IPC by Arrow C++ or nanoarrow). See GH-462.
        [Theory]
        [MemberData(nameof(VariableBinaryTypes))]
        public void TestConcatenateVariableBinaryWithEmptyOffsetsBuffer(IArrowType type)
        {
            IArrowArray empty = ArrowArrayFactory.BuildArray(new ArrayData(
                type, length: 0, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, ArrowBuffer.Empty, ArrowBuffer.Empty }));

            IArrowArray first = BuildVariableBinaryArray(type, "a", null);
            IArrowArray second = BuildVariableBinaryArray(type, "bc");
            IArrowArray expected = BuildVariableBinaryArray(type, "a", null, "bc");

            IArrowArray actual = ArrowArrayConcatenator.Concatenate(new[] { empty, first, empty, second, empty });
            ArrowReaderVerifier.CompareArrays(expected, actual, strictCompare: false);

            IArrowArray allEmpty = ArrowArrayConcatenator.Concatenate(new[] { empty, empty });
            Assert.Equal(0, allEmpty.Length);
            Assert.Equal(type.TypeId, allEmpty.Data.DataType.TypeId);
        }

        private static IArrowArray BuildVariableBinaryArray(IArrowType type, params string[] values)
        {
            // Binary arrays share the layout of the corresponding string arrays.
            IArrowArray strings;
            if (type is LargeStringType || type is LargeBinaryType)
            {
                var builder = new LargeStringArray.Builder();
                foreach (string value in values)
                {
                    if (value == null) builder.AppendNull(); else builder.Append(value);
                }
                strings = builder.Build();
            }
            else
            {
                var builder = new StringArray.Builder();
                foreach (string value in values)
                {
                    if (value == null) builder.AppendNull(); else builder.Append(value);
                }
                strings = builder.Build();
            }

            ArrayData data = strings.Data;
            return ArrowArrayFactory.BuildArray(new ArrayData(type, data.Length, data.NullCount, data.Offset, data.Buffers));
        }

        private static void AssertConcatenateAllEmptyNestedArraysKeepsChild(IArrowArray first, IArrowArray second)
        {
            IArrowArray result = ArrowArrayConcatenator.Concatenate(new[] { first, second });

            Assert.Equal(0, result.Length);
            Assert.NotNull(result.Data.Children);
            Assert.Single(result.Data.Children);
            Assert.NotNull(result.Data.Children[0]);
            Assert.Equal(0, result.Data.Children[0].Length);
        }

        private static void AssertConcatenateNullOnlyListViewArraysKeepsChild(IArrowArray first, IArrowArray second)
        {
            IArrowArray result = ArrowArrayConcatenator.Concatenate(new[] { first, second });

            Assert.Equal(2, result.Length);
            Assert.Equal(2, result.NullCount);
            Assert.NotNull(result.Data.Children);
            Assert.Single(result.Data.Children);
            Assert.NotNull(result.Data.Children[0]);
            Assert.Equal(0, result.Data.Children[0].Length);
        }

        [Fact]
        public void TestRunEndEncodedInt32RunEnds()
        {
            // First array: runs [3, 7], values ["A", "B"], logical length 7
            var first = new RunEndEncodedArray(
                new Int32Array.Builder().AppendRange(new[] { 3, 7 }).Build(),
                new StringArray.Builder().AppendRange(new[] { "A", "B" }).Build());

            // Second array: runs [2, 5], values ["C", "D"], logical length 5
            var second = new RunEndEncodedArray(
                new Int32Array.Builder().AppendRange(new[] { 2, 5 }).Build(),
                new StringArray.Builder().AppendRange(new[] { "C", "D" }).Build());

            var concatenated = (RunEndEncodedArray)ArrowArrayConcatenator.Concatenate(
                new IArrowArray[] { first, second });

            Assert.Equal(12, concatenated.Length);
            Assert.Equal(new[] { 3, 7, 9, 12 }, ((Int32Array)concatenated.RunEnds).Values.ToArray());
            var values = (StringArray)concatenated.Values;
            Assert.Equal(4, values.Length);
            Assert.Equal("A", values.GetString(0));
            Assert.Equal("B", values.GetString(1));
            Assert.Equal("C", values.GetString(2));
            Assert.Equal("D", values.GetString(3));
        }

        [Fact]
        public void TestRunEndEncodedInt16RunEnds()
        {
            var first = new RunEndEncodedArray(
                new Int16Array.Builder().AppendRange(new short[] { 2, 5 }).Build(),
                new Int32Array.Builder().AppendRange(new[] { 10, 20 }).Build());

            var second = new RunEndEncodedArray(
                new Int16Array.Builder().AppendRange(new short[] { 1, 4 }).Build(),
                new Int32Array.Builder().AppendRange(new[] { 30, 40 }).Build());

            var concatenated = (RunEndEncodedArray)ArrowArrayConcatenator.Concatenate(
                new IArrowArray[] { first, second });

            Assert.Equal(9, concatenated.Length);
            Assert.Equal(new short[] { 2, 5, 6, 9 }, ((Int16Array)concatenated.RunEnds).Values.ToArray());
            Assert.Equal(new[] { 10, 20, 30, 40 }, ((Int32Array)concatenated.Values).Values.ToArray());
        }

        [Fact]
        public void TestRunEndEncodedInt64RunEnds()
        {
            var first = new RunEndEncodedArray(
                new Int64Array.Builder().AppendRange(new long[] { 4 }).Build(),
                new Int64Array.Builder().AppendRange(new long[] { 100 }).Build());

            var second = new RunEndEncodedArray(
                new Int64Array.Builder().AppendRange(new long[] { 2, 6 }).Build(),
                new Int64Array.Builder().AppendRange(new long[] { 200, 300 }).Build());

            var third = new RunEndEncodedArray(
                new Int64Array.Builder().AppendRange(new long[] { 3 }).Build(),
                new Int64Array.Builder().AppendRange(new long[] { 400 }).Build());

            var concatenated = (RunEndEncodedArray)ArrowArrayConcatenator.Concatenate(
                new IArrowArray[] { first, second, third });

            Assert.Equal(13, concatenated.Length);
            Assert.Equal(new long[] { 4, 6, 10, 13 }, ((Int64Array)concatenated.RunEnds).Values.ToArray());
            Assert.Equal(new long[] { 100, 200, 300, 400 }, ((Int64Array)concatenated.Values).Values.ToArray());
        }

        [Fact]
        public void TestRunEndEncodedSlicedInputs()
        {
            // Underlying: runs [3, 7, 10], values ["A", "B", "C"], logical length 10
            // Slice to logical [2, 8) → covers position 2 in run "A", positions 3..6 in run "B",
            //   position 7 in run "C". New logical length 6.
            var firstFull = new RunEndEncodedArray(
                new Int32Array.Builder().AppendRange(new[] { 3, 7, 10 }).Build(),
                new StringArray.Builder().AppendRange(new[] { "A", "B", "C" }).Build());
            var firstSliced = (RunEndEncodedArray)ArrowArrayFactory.Slice(firstFull, 2, 6);

            // Underlying: runs [4, 8], values ["X", "Y"], logical length 8
            // Slice to logical [3, 6) → position 3 in "X", positions 4..5 in "Y". New length 3.
            var secondFull = new RunEndEncodedArray(
                new Int32Array.Builder().AppendRange(new[] { 4, 8 }).Build(),
                new StringArray.Builder().AppendRange(new[] { "X", "Y" }).Build());
            var secondSliced = (RunEndEncodedArray)ArrowArrayFactory.Slice(secondFull, 3, 3);

            var concatenated = (RunEndEncodedArray)ArrowArrayConcatenator.Concatenate(
                new IArrowArray[] { firstSliced, secondSliced });

            Assert.Equal(9, concatenated.Length);
            // Expected runs after concatenation:
            //   "A" up to position 1 (was 1 element), "B" up to 5 (4 elements), "C" up to 6 (1 element),
            //   "X" up to 7 (1 element), "Y" up to 9 (2 elements).
            Assert.Equal(new[] { 1, 5, 6, 7, 9 }, ((Int32Array)concatenated.RunEnds).Values.ToArray());
            var values = (StringArray)concatenated.Values;
            Assert.Equal(5, values.Length);
            Assert.Equal("A", values.GetString(0));
            Assert.Equal("B", values.GetString(1));
            Assert.Equal("C", values.GetString(2));
            Assert.Equal("X", values.GetString(3));
            Assert.Equal("Y", values.GetString(4));
        }

        [Fact]
        public void TestRunEndEncodedMismatchedRunEndsTypeThrows()
        {
            var int32RunEnds = new RunEndEncodedArray(
                new Int32Array.Builder().AppendRange(new[] { 2 }).Build(),
                new StringArray.Builder().AppendRange(new[] { "A" }).Build());

            var int16RunEnds = new RunEndEncodedArray(
                new Int16Array.Builder().AppendRange(new short[] { 3 }).Build(),
                new StringArray.Builder().AppendRange(new[] { "B" }).Build());

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { int32RunEnds, int16RunEnds }));
            Assert.Contains("run-ends type", ex.Message);
        }

        [Fact]
        public void TestRunEndEncodedMismatchedValuesTypeThrows()
        {
            var stringValues = new RunEndEncodedArray(
                new Int32Array.Builder().AppendRange(new[] { 2 }).Build(),
                new StringArray.Builder().AppendRange(new[] { "A" }).Build());

            var intValues = new RunEndEncodedArray(
                new Int32Array.Builder().AppendRange(new[] { 3 }).Build(),
                new Int32Array.Builder().AppendRange(new[] { 99 }).Build());

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { stringValues, intValues }));
            Assert.Contains("values type", ex.Message);
        }

        [Fact]
        public void TestRunEndEncodedAllEmptyInputs()
        {
            // Use String values (3 buffers) and Int32 children (2 buffers) so that any
            // wrong-shape empty placeholder would crash array construction.
            RunEndEncodedArray MakeEmpty() => new RunEndEncodedArray(
                new Int32Array.Builder().Build(),
                new StringArray.Builder().Build());

            var concatenated = (RunEndEncodedArray)ArrowArrayConcatenator.Concatenate(
                new IArrowArray[] { MakeEmpty(), MakeEmpty(), MakeEmpty() });

            Assert.Equal(0, concatenated.Length);
            Assert.Equal(0, concatenated.RunEnds.Length);
            Assert.Equal(0, concatenated.Values.Length);
            Assert.IsType<Int32Array>(concatenated.RunEnds);
            Assert.IsType<StringArray>(concatenated.Values);
        }

        [Fact]
        public void TestRunEndEncodedWithEmptyInput()
        {
            var empty = new RunEndEncodedArray(
                new Int32Array.Builder().Build(),
                new StringArray.Builder().Build());

            var nonEmpty = new RunEndEncodedArray(
                new Int32Array.Builder().AppendRange(new[] { 2, 4 }).Build(),
                new StringArray.Builder().AppendRange(new[] { "A", "B" }).Build());

            var concatenated = (RunEndEncodedArray)ArrowArrayConcatenator.Concatenate(
                new IArrowArray[] { empty, nonEmpty, empty });

            Assert.Equal(4, concatenated.Length);
            Assert.Equal(new[] { 2, 4 }, ((Int32Array)concatenated.RunEnds).Values.ToArray());
            var values = (StringArray)concatenated.Values;
            Assert.Equal("A", values.GetString(0));
            Assert.Equal("B", values.GetString(1));
        }

        [Fact]
        public void TestExtensionArrays()
        {
            var guids = new[] { Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid() };
            var a = new GuidArray.Builder().Append(guids[0]).AppendNull().Build();
            var b = new GuidArray.Builder().Append(guids[1]).Append(guids[2]).Build();

            var concatenated = Assert.IsType<GuidArray>(ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));

            Assert.Equal(4, concatenated.Length);
            Assert.Equal(1, concatenated.NullCount);
            Assert.Equal(new Guid?[] { guids[0], null, guids[1], guids[2] }, concatenated.ToArray());
        }

        [Fact]
        public void TestListOfExtensionArrays()
        {
            var guids = new[] { Guid.NewGuid(), Guid.NewGuid() };
            ListArray List(Guid guid)
            {
                var values = new GuidArray.Builder().Append(guid).Build();
                var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(1).Build();
                return new ListArray(new ListType(GuidType.Default), 1, offsets, values, ArrowBuffer.Empty);
            }

            var concatenated = (ListArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { List(guids[0]), List(guids[1]) });

            var values = Assert.IsType<GuidArray>(concatenated.Values);
            Assert.Equal(new Guid?[] { guids[0], guids[1] }, values.ToArray());
        }

        [Fact]
        public void TestMismatchedExtensionTypesThrow()
        {
            var a = new GuidArray.Builder().Append(Guid.NewGuid()).Build();
            var b = new FixedSizeBinaryArray(new ArrayData(new FixedSizeBinaryType(16), a.Length, 0, 0, a.Data.Buffers));

            Assert.Throws<ArgumentException>(() => ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
        }

        [Fact]
        public void TestStringViewResultOutlivesInputs()
        {
            var a = BuildStringView("a string longer than twelve bytes");
            var b = BuildStringView("another string longer than twelve");

            var concatenated = (StringViewArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b });
            a.Dispose();
            b.Dispose();

            Assert.Equal("a string longer than twelve bytes", concatenated.GetString(0));
            Assert.Equal("another string longer than twelve", concatenated.GetString(1));
            concatenated.Dispose();
        }

        [Fact]
        public void TestStringViewResultOutlivesSharedSliceInputs()
        {
            var source = BuildStringView("a string longer than twelve bytes", "another string longer than twelve");
            var a = new StringViewArray(source.Data.SliceShared(0, 1));
            var b = new StringViewArray(source.Data.SliceShared(1, 1));
            source.Dispose();

            var concatenated = (StringViewArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b });
            a.Dispose();
            b.Dispose();

            Assert.Equal("a string longer than twelve bytes", concatenated.GetString(0));
            Assert.Equal("another string longer than twelve", concatenated.GetString(1));
            concatenated.Dispose();
        }

        [Fact]
        public void TestStringViewWithEmptyInputHavingDataBuffers()
        {
            var empty = new StringViewArray(BuildStringView("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzz").Data.Slice(0, 0));
            var b = BuildStringView("another string longer than twelve");
            var c = BuildStringView("short", "yet another string longer than twelve");

            var concatenated = (StringViewArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { empty, b, empty, c, empty });

            Assert.Equal(3, concatenated.Length);
            Assert.Equal("another string longer than twelve", concatenated.GetString(0));
            Assert.Equal("short", concatenated.GetString(1));
            Assert.Equal("yet another string longer than twelve", concatenated.GetString(2));
        }

        [Fact]
        public void TestSingleElementResultOutlivesInput()
        {
            var array = BuildStringView("a string longer than twelve bytes");

            var concatenated = (StringViewArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { array });
            array.Dispose();

            Assert.Equal("a string longer than twelve bytes", concatenated.GetString(0));
            concatenated.Dispose();
        }

        [Fact]
        public void TestListWithSingleNonEmptyInputOutlivesInputs()
        {
            var builder = new ListArray.Builder(StringType.Default);
            var valueBuilder = (StringArray.Builder)builder.ValueBuilder;
            builder.Append();
            valueBuilder.Append("x");
            valueBuilder.Append("y");
            var nonEmpty = builder.Build();
            var empty = new ListArray.Builder(StringType.Default).Build();

            var concatenated = (ListArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { empty, nonEmpty });
            nonEmpty.Dispose();
            empty.Dispose();

            var values = (StringArray)concatenated.Values;
            Assert.Equal("x", values.GetString(0));
            Assert.Equal("y", values.GetString(1));
            concatenated.Dispose();
        }

        [Fact]
        public void TestRunEndEncodedWithSingleNonEmptyInputOutlivesInputs()
        {
            var empty = new RunEndEncodedArray(
                new Int32Array.Builder().Build(),
                new StringArray.Builder().Build());
            var nonEmpty = new RunEndEncodedArray(
                new Int32Array.Builder().AppendRange(new[] { 2, 4 }).Build(),
                new StringArray.Builder().AppendRange(new[] { "A", "B" }).Build());

            var concatenated = (RunEndEncodedArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { empty, nonEmpty });
            nonEmpty.Dispose();
            empty.Dispose();

            var values = (StringArray)concatenated.Values;
            Assert.Equal("A", values.GetString(0));
            Assert.Equal("B", values.GetString(1));
            concatenated.Dispose();
        }

        private static StringViewArray BuildStringView(params string[] values)
        {
            var builder = new StringViewArray.Builder();
            foreach (string value in values)
            {
                builder.Append(value);
            }
            return builder.Build();
        }

        private static IEnumerable<Tuple<List<IArrowArray>, IArrowArray>> GenerateTestData(bool slicedArrays = false)
        {
            var targetTypes = new List<IArrowType>() {
                    BooleanType.Default,
                    Int8Type.Default,
                    Int16Type.Default,
                    Int32Type.Default,
                    Int64Type.Default,
                    UInt8Type.Default,
                    UInt16Type.Default,
                    UInt32Type.Default,
                    UInt64Type.Default,
                    FloatType.Default,
                    DoubleType.Default,
                    BinaryType.Default,
                    BinaryViewType.Default,
                    StringType.Default,
                    StringViewType.Default,
                    Date32Type.Default,
                    Date64Type.Default,
                    TimestampType.Default,
                    new Decimal32Type(7, 3),
                    new Decimal64Type(14, 4),
                    new Decimal128Type(14, 10),
                    new Decimal256Type(14, 10),
                    LargeBinaryType.Default,
                    LargeStringType.Default,
                    new LargeListType(Int64Type.Default),
                    new ListType(Int64Type.Default),
                    new ListViewType(Int64Type.Default),
                    new LargeListViewType(Int64Type.Default),
                    new StructType(new List<Field>{
                        new Field.Builder().Name("Strings").DataType(StringType.Default).Nullable(true).Build(),
                        new Field.Builder().Name("Ints").DataType(Int32Type.Default).Nullable(true).Build()
                    }),
                    new FixedSizeListType(Int32Type.Default, 2),
                    new UnionType(
                        new List<Field>{
                            new Field.Builder().Name("Strings").DataType(StringType.Default).Nullable(true).Build(),
                            new Field.Builder().Name("Ints").DataType(Int32Type.Default).Nullable(true).Build()
                        },
                        new[] { 0, 1 },
                        UnionMode.Sparse
                    ),
                    new UnionType(
                        new List<Field>{
                            new Field.Builder().Name("Strings").DataType(StringType.Default).Nullable(true).Build(),
                            new Field.Builder().Name("Ints").DataType(Int32Type.Default).Nullable(true).Build()
                        },
                        new[] { 0, 1 },
                        UnionMode.Dense
                    ),
                    new MapType(
                        new Field.Builder().Name("key").DataType(StringType.Default).Nullable(false).Build(),
                        new Field.Builder().Name("value").DataType(Int32Type.Default).Nullable(true).Build(),
                        keySorted: false),
                    IntervalType.YearMonth,
                    IntervalType.DayTime,
                    IntervalType.MonthDayNanosecond,
                };

            // Union type ids don't have to be the child indices.
            foreach (int[] typeIds in new[] { new[] { 1, 0 }, new[] { 5, 7 } })
            {
                foreach (UnionMode mode in new[] { UnionMode.Sparse, UnionMode.Dense })
                {
                    targetTypes.Add(new UnionType(
                        new List<Field>{
                            new Field.Builder().Name("Strings").DataType(StringType.Default).Nullable(true).Build(),
                            new Field.Builder().Name("Ints").DataType(Int32Type.Default).Nullable(true).Build()
                        },
                        typeIds,
                        mode));
                }
            }

            foreach (IArrowType type in targetTypes)
            {
                var creator = new TestDataGenerator(slicedArrays);
                type.Accept(creator);
                yield return Tuple.Create(creator.TestTargetArrayList, creator.ExpectedArray);
            }
        }

        private class TestDataGenerator :
            IArrowTypeVisitor<BooleanType>,
            IArrowTypeVisitor<Int8Type>,
            IArrowTypeVisitor<Int16Type>,
            IArrowTypeVisitor<Int32Type>,
            IArrowTypeVisitor<Int64Type>,
            IArrowTypeVisitor<UInt8Type>,
            IArrowTypeVisitor<UInt16Type>,
            IArrowTypeVisitor<UInt32Type>,
            IArrowTypeVisitor<UInt64Type>,
            IArrowTypeVisitor<FloatType>,
            IArrowTypeVisitor<DoubleType>,
            IArrowTypeVisitor<BinaryType>,
            IArrowTypeVisitor<BinaryViewType>,
            IArrowTypeVisitor<StringType>,
            IArrowTypeVisitor<StringViewType>,
            IArrowTypeVisitor<Decimal32Type>,
            IArrowTypeVisitor<Decimal64Type>,
            IArrowTypeVisitor<Decimal128Type>,
            IArrowTypeVisitor<Decimal256Type>,
            IArrowTypeVisitor<Date32Type>,
            IArrowTypeVisitor<Date64Type>,
            IArrowTypeVisitor<DurationType>,
            IArrowTypeVisitor<IntervalType>,
            IArrowTypeVisitor<TimestampType>,
            IArrowTypeVisitor<ListType>,
            IArrowTypeVisitor<ListViewType>,
            IArrowTypeVisitor<FixedSizeListType>,
            IArrowTypeVisitor<StructType>,
            IArrowTypeVisitor<UnionType>,
            IArrowTypeVisitor<LargeBinaryType>,
            IArrowTypeVisitor<LargeStringType>,
            IArrowTypeVisitor<LargeListType>,
            IArrowTypeVisitor<LargeListViewType>,
            IArrowTypeVisitor<MapType>
        {
            private readonly List<List<int?>> _baseData;

            private readonly int _baseDataListCount;

            private readonly int _resultTotalElementCount;

            private readonly List<(int Offset, int Length)> _sliceParameters = null;

            public List<IArrowArray> TestTargetArrayList { get; }
            public IArrowArray ExpectedArray { get; private set; }

            public TestDataGenerator(bool slicedArrays)
            {
                _baseData = new List<List<int?>> {
                    new List<int?> { 1, 2, 3, 4, 5, 6 },
                    new List<int?> { 100, 101, null, 102, null, 103 },
                    new List<int?> { null, null },
                    new List<int?> { },
                    new List<int?> { 11, null, 12, 13, 14 },
                };

                if (slicedArrays)
                {
                    _sliceParameters = new List<(int, int)>
                    {
                        (2, 3),
                        (0, 5),
                        (0, 2),
                        (0, 0),
                        (1, 4),
                    };
                }

                _baseDataListCount = _baseData.Count;
                _resultTotalElementCount = slicedArrays
                    ? _sliceParameters.Sum(p => p.Length)
                    : _baseData.Sum(baseList => baseList.Count);

                TestTargetArrayList = new List<IArrowArray>(_baseDataListCount);
            }

            public void Visit(BooleanType type) => GenerateTestData<bool, BooleanArray, BooleanArray.Builder>(type, x => x % 2 == 0);
            public void Visit(Int8Type type) => GenerateTestData<sbyte, Int8Array, Int8Array.Builder>(type, x => (sbyte)x);
            public void Visit(Int16Type type) => GenerateTestData<short, Int16Array, Int16Array.Builder>(type, x => (short)x);
            public void Visit(Int32Type type) => GenerateTestData<int, Int32Array, Int32Array.Builder>(type, x => x);
            public void Visit(Int64Type type) => GenerateTestData<long, Int64Array, Int64Array.Builder>(type, x => x);
            public void Visit(UInt8Type type) => GenerateTestData<byte, UInt8Array, UInt8Array.Builder>(type, x => (byte)x);
            public void Visit(UInt16Type type) => GenerateTestData<ushort, UInt16Array, UInt16Array.Builder>(type, x => (ushort)x);
            public void Visit(UInt32Type type) => GenerateTestData<uint, UInt32Array, UInt32Array.Builder>(type, x => (uint)x);
            public void Visit(UInt64Type type) => GenerateTestData<ulong, UInt64Array, UInt64Array.Builder>(type, x => (ulong)x);
            public void Visit(FloatType type) => GenerateTestData<float, FloatArray, FloatArray.Builder>(type, x => x);
            public void Visit(DoubleType type) => GenerateTestData<double, DoubleArray, DoubleArray.Builder>(type, x => x);
            public void Visit(Date32Type type) => GenerateTestData<DateTime, Date32Array, Date32Array.Builder>(type, x => DateTime.MinValue.AddDays(x));
            public void Visit(Date64Type type) => GenerateTestData<DateTime, Date64Array, Date64Array.Builder>(type, x => DateTime.MinValue.AddDays(x));

            public void Visit(Decimal32Type type) => GenerateTestData<Decimal32Array, Decimal32Array.Builder>(type, (builder, x) => builder.Append(x));
            public void Visit(Decimal64Type type) => GenerateTestData<Decimal64Array, Decimal64Array.Builder>(type, (builder, x) => builder.Append(x));
            public void Visit(Decimal128Type type) => GenerateTestData<Decimal128Array, Decimal128Array.Builder>(type, (builder, x) => builder.Append(x));
            public void Visit(Decimal256Type type) => GenerateTestData<Decimal256Array, Decimal256Array.Builder>(type, (builder, x) => builder.Append(x));

            public void Visit(TimestampType type)
            {
                DateTimeOffset basis = DateTimeOffset.UtcNow;
                GenerateTestData<TimestampArray, TimestampArray.Builder>(type, (builder, x) => builder.Append(basis.AddMilliseconds(x)));
            }

            public void Visit(DurationType type) => GenerateTestData<long, DurationArray, DurationArray.Builder>(type, x => (long)x);

            public void Visit(IntervalType type)
            {
                switch (type.Unit)
                {
                    case IntervalUnit.YearMonth:
                        GenerateTestData<YearMonthInterval, YearMonthIntervalArray, YearMonthIntervalArray.Builder>(
                            type, x => new YearMonthInterval(x));
                        break;

                    case IntervalUnit.DayTime:
                        GenerateTestData<DayTimeInterval, DayTimeIntervalArray, DayTimeIntervalArray.Builder>(
                            type, x => new DayTimeInterval(100 - 50 * x, 100 * x));
                        break;

                    case IntervalUnit.MonthDayNanosecond:
                        GenerateTestData<MonthDayNanosecondInterval, MonthDayNanosecondIntervalArray, MonthDayNanosecondIntervalArray.Builder>(
                            type, x => new MonthDayNanosecondInterval(x, 5 - x, 100 * x));
                        break;

                    default:
                        throw new InvalidOperationException($"unsupported interval unit <{type.Unit}>");
                }
            }

            public void Visit(BinaryType type) =>
                GenerateTestData<BinaryArray, BinaryArray.Builder>(type, (builder, x) =>
                {
                    if (x % 2 == 0)
                    {
                        builder.Append((byte)x);
                    }
                    else
                    {
                        builder.Append(new byte[] { (byte)x, (byte)(x + 1) }.AsSpan());
                    }
                });

            public void Visit(BinaryViewType type) =>
                GenerateTestData<BinaryViewArray, BinaryViewArray.Builder>(type, (builder, x) =>
                {
                    if (x % 2 == 0)
                    {
                        builder.Append((byte)x);
                    }
                    else
                    {
                        builder.Append(new byte[] { (byte)x, (byte)(x + 1) }.AsSpan());
                    }
                });

            public void Visit(StringType type) =>
                GenerateTestData<StringArray, StringArray.Builder>(type, (builder, x) => builder.Append(x.ToString()));

            public void Visit(StringViewType type) =>
                GenerateTestData<StringViewArray, StringViewArray.Builder>(type, (builder, x) => builder.Append(x.ToString()));

            public void Visit(ListType type) =>
                GenerateTestData<ListArray, ListArray.Builder>(type, (builder, x) =>
                {
                    builder.Append();
                    ((Int64Array.Builder)builder.ValueBuilder).Append(x);
                }, initAction: (builder, length) =>
                {
                    builder.Reserve(length);
                    builder.ValueBuilder.Reserve(length);
                });

            public void Visit(ListViewType type) =>
                GenerateTestData<ListViewArray, ListViewArray.Builder>(type, (builder, x) =>
                {
                    builder.Append();
                    ((Int64Array.Builder)builder.ValueBuilder).Append(x);
                }, initAction: (builder, length) =>
                {
                    builder.Reserve(length);
                    builder.ValueBuilder.Reserve(length);
                });

            public void Visit(FixedSizeListType type) =>
                GenerateTestData<FixedSizeListArray, FixedSizeListArray.Builder>(type, (builder, x) =>
                {
                    builder.Append();
                    var valueBuilder = (Int32Array.Builder)builder.ValueBuilder;
                    for (int i = 0; i < type.ListSize; ++i)
                    {
                        valueBuilder.Append(x);
                    }
                }, initAction: (builder, length) =>
                {
                    builder.Reserve(length);
                    builder.ValueBuilder.Reserve(length * type.ListSize);
                });

            public void Visit(StructType type)
            {
                // TODO: Make data from type fields.

                // The following can be improved with a Builder class for StructArray.
                StringArray.Builder resultStringBuilder = new StringArray.Builder().Reserve(_resultTotalElementCount);
                Int32Array.Builder resultInt32Builder = new Int32Array.Builder().Reserve(_resultTotalElementCount);
                ArrowBuffer.BitmapBuilder resultNullBitmapBuilder = new ArrowBuffer.BitmapBuilder().Reserve(_resultTotalElementCount);
                int resultNullCount = 0;

                for (int i = 0; i < _baseData.Count; i++)
                {
                    List<int?> dataList = _baseData[i];
                    StringArray.Builder stringBuilder = new StringArray.Builder().Reserve(dataList.Count);
                    Int32Array.Builder int32Builder = new Int32Array.Builder().Reserve(dataList.Count);
                    ArrowBuffer.BitmapBuilder nullBitmapBuilder = new ArrowBuffer.BitmapBuilder().Reserve(dataList.Count);
                    int nullCount = 0;

                    for (int j = 0; j < dataList.Count; ++j)
                    {
                        var value = dataList[j];
                        if (value.HasValue)
                        {
                            nullBitmapBuilder.Append(true);
                            stringBuilder.Append(value.Value.ToString());
                            int32Builder.Append(value.Value);

                            if (IncludeInResult(i, j))
                            {
                                resultNullBitmapBuilder.Append(true);
                                resultStringBuilder.Append(value.Value.ToString());
                                resultInt32Builder.Append(value.Value);
                            }
                        }
                        else
                        {
                            nullCount++;
                            nullBitmapBuilder.Append(false);
                            stringBuilder.Append("");
                            int32Builder.Append(0);

                            if (IncludeInResult(i, j))
                            {
                                resultNullCount++;
                                resultNullBitmapBuilder.Append(false);
                                resultStringBuilder.Append("");
                                resultInt32Builder.Append(0);
                            }
                        }
                    }

                    var arrays = new List<Array>
                    {
                        stringBuilder.Build(),
                        int32Builder.Build(),
                    };

                    TestTargetArrayList.Add(SliceTargetArray(
                        new StructArray(type, dataList.Count, arrays, nullBitmapBuilder.Build(), nullCount), i));
                }

                var resultArrays = new List<Array>
                {
                    resultStringBuilder.Build(),
                    resultInt32Builder.Build(),
                };

                ExpectedArray = new StructArray(
                    type, _resultTotalElementCount, resultArrays, resultNullBitmapBuilder.Build(), resultNullCount);
            }

            public void Visit(UnionType type)
            {
                bool isDense = type.Mode == UnionMode.Dense;

                StringArray.Builder stringResultBuilder = new StringArray.Builder().Reserve(_resultTotalElementCount);
                Int32Array.Builder intResultBuilder = new Int32Array.Builder().Reserve(_resultTotalElementCount);
                ArrowBuffer.Builder<byte> typeResultBuilder = new ArrowBuffer.Builder<byte>().Reserve(_resultTotalElementCount);
                ArrowBuffer.Builder<int> offsetResultBuilder = new ArrowBuffer.Builder<int>().Reserve(_resultTotalElementCount);
                int resultNullCount = 0;

                for (int i = 0; i < _baseDataListCount; i++)
                {
                    List<int?> dataList = _baseData[i];
                    StringArray.Builder stringBuilder = new StringArray.Builder().Reserve(dataList.Count);
                    Int32Array.Builder intBuilder = new Int32Array.Builder().Reserve(dataList.Count);
                    ArrowBuffer.Builder<byte> typeBuilder = new ArrowBuffer.Builder<byte>().Reserve(dataList.Count);
                    ArrowBuffer.Builder<int> offsetBuilder = new ArrowBuffer.Builder<int>().Reserve(dataList.Count);
                    int nullCount = 0;

                    for (int j = 0; j < dataList.Count; j++)
                    {
                        bool includeInResult = IncludeInResult(i, j);
                        byte index = (byte)Math.Min(j % 3, 1);
                        byte typeId = (byte)type.TypeIds[index];
                        int? intValue = (index == 1) ? dataList[j] : null;
                        string stringValue = (index == 1) ? null : dataList[j]?.ToString();
                        typeBuilder.Append(typeId);
                        if (includeInResult)
                        {
                            typeResultBuilder.Append(typeId);
                        }

                        if (isDense)
                        {
                            if (index == 0)
                            {
                                offsetBuilder.Append(stringBuilder.Length);
                                stringBuilder.Append(stringValue);
                                if (includeInResult)
                                {
                                    offsetResultBuilder.Append(stringResultBuilder.Length);
                                }
                                // For dense mode, concatenation doesn't slice the child arrays, so always
                                // add the value to the result.
                                stringResultBuilder.Append(stringValue);
                            }
                            else
                            {
                                offsetBuilder.Append(intBuilder.Length);
                                intBuilder.Append(intValue);
                                if (includeInResult)
                                {
                                    offsetResultBuilder.Append(intResultBuilder.Length);
                                }
                                intResultBuilder.Append(intValue);
                            }
                        }
                        else
                        {
                            stringBuilder.Append(stringValue);
                            intBuilder.Append(intValue);
                            if (includeInResult)
                            {
                                stringResultBuilder.Append(stringValue);
                                intResultBuilder.Append(intValue);
                            }
                        }

                        if (dataList[j] == null)
                        {
                            nullCount++;
                            if (includeInResult)
                            {
                                resultNullCount++;
                            }
                        }
                    }

                    ArrowBuffer[] buffers;
                    if (isDense)
                    {
                        buffers = new[] { typeBuilder.Build(), offsetBuilder.Build() };
                    }
                    else
                    {
                        buffers = new[] { typeBuilder.Build() };
                    }

                    var unionArray = UnionArray.Create(new ArrayData(
                        type, dataList.Count, nullCount, 0, buffers,
                        new[] { stringBuilder.Build().Data, intBuilder.Build().Data }));
                    TestTargetArrayList.Add(SliceTargetArray(unionArray, i));
                }

                ArrowBuffer[] resultBuffers;
                if (isDense)
                {
                    resultBuffers = new[] { typeResultBuilder.Build(), offsetResultBuilder.Build() };
                }
                else
                {
                    resultBuffers = new[] { typeResultBuilder.Build() };
                }

                ExpectedArray = UnionArray.Create(new ArrayData(
                    type, _resultTotalElementCount, resultNullCount, 0, resultBuffers,
                        new[] { stringResultBuilder.Build().Data, intResultBuilder.Build().Data }));
            }

            public void Visit(LargeBinaryType type) =>
                GenerateTestData<LargeBinaryArray, LargeBinaryArray.Builder>(type, (builder, x) =>
                {
                    if (x % 2 == 0)
                    {
                        builder.Append((byte)x);
                    }
                    else
                    {
                        builder.Append(new byte[] { (byte)x, (byte)(x + 1) }.AsSpan());
                    }
                });

            public void Visit(LargeStringType type) =>
                GenerateTestData<LargeStringArray, LargeStringArray.Builder>(type, (builder, x) => builder.Append(x.ToString()));

            public void Visit(LargeListType type) =>
                GenerateTestData<LargeListArray, LargeListArray.Builder>(type, (builder, x) =>
                {
                    builder.Append();
                    ((Int64Array.Builder)builder.ValueBuilder).Append(x);
                }, initAction: (builder, length) =>
                {
                    builder.Reserve(length);
                    builder.ValueBuilder.Reserve(length);
                });

            public void Visit(LargeListViewType type) =>
                GenerateTestData<LargeListViewArray, LargeListViewArray.Builder>(type, (builder, x) =>
                {
                    builder.Append();
                    ((Int64Array.Builder)builder.ValueBuilder).Append(x);
                }, initAction: (builder, length) =>
                {
                    builder.Reserve(length);
                    builder.ValueBuilder.Reserve(length);
                });

            public void Visit(MapType type) =>
                GenerateTestData<MapArray, MapArray.Builder>(type, (builder, x) =>
                {
                    var keyBuilder = (StringArray.Builder)builder.KeyBuilder;
                    var valueBuilder = (Int32Array.Builder)builder.ValueBuilder;

                    builder.Append();
                    keyBuilder.Append(x.ToString());
                    valueBuilder.Append(x);
                }, initAction: (builder, length) =>
                {
                    builder.Reserve(length);
                    builder.KeyBuilder.Reserve(length);
                    builder.ValueBuilder.Reserve(length);
                });

            public void Visit(IArrowType type)
            {
                throw new NotImplementedException();
            }

            private void GenerateTestData<T, TArray, TArrayBuilder>(IArrowType type, Func<int, T> generator)
                where TArrayBuilder : IArrowArrayBuilder<T, TArray, TArrayBuilder>
                where TArray : IArrowArray
            {
                GenerateTestData<TArray, TArrayBuilder>(type, (builder, x) => builder.Append(generator(x)));
            }

            private void GenerateTestData<TArray, TArrayBuilder>(
                IArrowType type, Action<TArrayBuilder, int> buildAction, Action<TArrayBuilder, int> initAction = null)
                where TArrayBuilder : IArrowArrayBuilder<TArray, TArrayBuilder>
                where TArray : IArrowArray
            {
                var resultBuilder = (TArrayBuilder)ArrowArrayBuilderFactory.Build(type);
                if (initAction != null)
                {
                    initAction(resultBuilder, _resultTotalElementCount);
                }
                else
                {
                    resultBuilder.Reserve(_resultTotalElementCount);
                }

                for (int i = 0; i < _baseDataListCount; i++)
                {
                    List<int?> dataList = _baseData[i];
                    var builder = (TArrayBuilder)ArrowArrayBuilderFactory.Build(type);
                    if (initAction != null)
                    {
                        initAction(builder, dataList.Count);
                    }
                    else
                    {
                        builder.Reserve(dataList.Count);
                    }

                    for (int j = 0; j < dataList.Count; ++j)
                    {
                        var value = dataList[j];
                        if (value.HasValue)
                        {
                            buildAction(builder, value.Value);
                            if (IncludeInResult(i, j))
                            {
                                buildAction(resultBuilder, value.Value);
                            }
                        }
                        else
                        {
                            builder.AppendNull();
                            if (IncludeInResult(i, j))
                            {
                                resultBuilder.AppendNull();
                            }
                        }
                    }

                    TestTargetArrayList.Add(SliceTargetArray(builder.Build(default), i));
                }

                ExpectedArray = resultBuilder.Build(default);
            }

            private bool IncludeInResult(int listIndex, int itemIndex)
            {
                if (_sliceParameters == null)
                {
                    // Unsliced arrays, all values are expected in the result
                    return true;
                }

                var sliceParameters = _sliceParameters[listIndex];
                return itemIndex >= sliceParameters.Offset &&
                       itemIndex < (sliceParameters.Offset + sliceParameters.Length);
            }

            private IArrowArray SliceTargetArray(IArrowArray array, int targetIndex)
            {
                if (_sliceParameters == null)
                {
                    return array;
                }

                return ArrowArrayFactory.Slice(
                    array, _sliceParameters[targetIndex].Offset, _sliceParameters[targetIndex].Length);
            }
        }

        // --- Parameterized type mismatch / compatibility tests ---

        [Fact]
        public void TestDecimal32ScaleMismatchThrows()
        {
            var a = new Decimal32Array.Builder(new Decimal32Type(7, 3)).Append(1).Build();
            var b = new Decimal32Array.Builder(new Decimal32Type(7, 2)).Append(2).Build();

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("scale", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void TestDecimal64ScaleMismatchThrows()
        {
            var a = new Decimal64Array.Builder(new Decimal64Type(14, 4)).Append(1).Build();
            var b = new Decimal64Array.Builder(new Decimal64Type(14, 2)).Append(2).Build();

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("scale", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void TestDecimal128ScaleMismatchThrows()
        {
            var a = new Decimal128Array.Builder(new Decimal128Type(14, 10)).Append(1).Build();
            var b = new Decimal128Array.Builder(new Decimal128Type(14, 5)).Append(2).Build();

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("scale", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void TestDecimal256ScaleMismatchThrows()
        {
            var a = new Decimal256Array.Builder(new Decimal256Type(14, 10)).Append(1).Build();
            var b = new Decimal256Array.Builder(new Decimal256Type(14, 3)).Append(2).Build();

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("scale", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void TestDecimal64PrecisionPromoted()
        {
            var a = new Decimal64Array.Builder(new Decimal64Type(10, 4)).Append(1).Append(2).Build();
            var b = new Decimal64Array.Builder(new Decimal64Type(14, 4)).Append(3).Build();
            var c = new Decimal64Array.Builder(new Decimal64Type(12, 4)).Append(4).Build();

            var result = ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b, c });
            var resultType = (Decimal64Type)result.Data.DataType;

            Assert.Equal(14, resultType.Precision);
            Assert.Equal(4, resultType.Scale);
            Assert.Equal(4, result.Length);
        }

        [Fact]
        public void TestDecimal128PrecisionPromoted()
        {
            var a = new Decimal128Array.Builder(new Decimal128Type(10, 5)).Append(1).Build();
            var b = new Decimal128Array.Builder(new Decimal128Type(20, 5)).Append(2).Build();

            var result = ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b });
            var resultType = (Decimal128Type)result.Data.DataType;

            Assert.Equal(20, resultType.Precision);
            Assert.Equal(5, resultType.Scale);
            Assert.Equal(2, result.Length);
        }

        [Fact]
        public void TestTimestampUnitMismatchThrows()
        {
            var a = new TimestampArray.Builder(new TimestampType(TimeUnit.Millisecond, "+00:00")).Append(DateTimeOffset.UtcNow).Build();
            var b = new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "+00:00")).Append(DateTimeOffset.UtcNow).Build();

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("time unit", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void TestTimestampTimezoneMismatchThrows()
        {
            var a = new TimestampArray.Builder(new TimestampType(TimeUnit.Millisecond, "+00:00")).Append(DateTimeOffset.UtcNow).Build();
            var b = new TimestampArray.Builder(new TimestampType(TimeUnit.Millisecond, "+05:00")).Append(DateTimeOffset.UtcNow).Build();

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("timezone", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void TestTime32UnitMismatchThrows()
        {
            var a = new Time32Array.Builder(new Time32Type(TimeUnit.Second)).Append(1).Build();
            var b = new Time32Array.Builder(new Time32Type(TimeUnit.Millisecond)).Append(2).Build();

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("time unit", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void TestTime64UnitMismatchThrows()
        {
            var a = new Time64Array.Builder(new Time64Type(TimeUnit.Microsecond)).Append(1).Build();
            var b = new Time64Array.Builder(new Time64Type(TimeUnit.Nanosecond)).Append(2).Build();

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("time unit", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void TestDurationUnitMismatchThrows()
        {
            var a = new DurationArray.Builder(DurationType.Second).Append(1).Build();
            var b = new DurationArray.Builder(DurationType.Nanosecond).Append(2).Build();

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("time unit", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void TestIntervalUnitMismatchThrows()
        {
            var a = new YearMonthIntervalArray.Builder().Append(new YearMonthInterval(1)).Build();
            var b = new DayTimeIntervalArray.Builder().Append(new DayTimeInterval(1, 100)).Build();

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("unit", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void TestFixedSizeBinaryWidthMismatchThrows()
        {
            var a = BuildFixedSizeBinaryArray(4, new byte[] { 1, 2, 3, 4 });
            var b = BuildFixedSizeBinaryArray(8, new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("byte width", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void TestFixedSizeListSizeMismatchThrows()
        {
            var a = BuildFixedSizeListArray(2, new[] { 1, 2, 3, 4 });
            var b = BuildFixedSizeListArray(3, new[] { 5, 6, 7, 8, 9, 10 });

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains("list size", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        private static StructArray BuildStructArray(IEnumerable<(string Name, bool Nullable)> fields, int value, int length = 1)
        {
            var fieldList = fields.Select(f => new Field(f.Name, Int32Type.Default, f.Nullable)).ToList();
            var children = fieldList.Select(_ =>
            {
                var builder = new Int32Array.Builder();
                for (int i = 0; i < length; i++)
                {
                    builder.Append(value);
                }
                return (IArrowArray)builder.Build();
            }).ToArray();
            return new StructArray(new StructType(fieldList), length, children, ArrowBuffer.Empty, 0);
        }

        private static Decimal128Array BuildDecimal128Array(int precision, int scale, int length, decimal value = 1m)
        {
            var builder = new Decimal128Array.Builder(new Decimal128Type(precision, scale));
            for (int i = 0; i < length; i++)
            {
                builder.Append(value);
            }
            return builder.Build();
        }

        private static IArrowArray WrapNested(string kind, IArrowArray child, int parentLength, string fieldName = "item", bool nullable = true)
        {
            var field = new Field(fieldName, child.Data.DataType, nullable);
            switch (kind)
            {
                case "list":
                    return new ListArray(
                        new ListType(field), parentLength,
                        parentLength == 0
                            ? new ArrowBuffer.Builder<int>().Append(0).Build()
                            : new ArrowBuffer.Builder<int>().Append(0).Append(child.Length).Build(),
                        child, ArrowBuffer.Empty, 0);
                case "large_list":
                    return new LargeListArray(
                        new LargeListType(field), parentLength,
                        parentLength == 0
                            ? new ArrowBuffer.Builder<long>().Append(0).Build()
                            : new ArrowBuffer.Builder<long>().Append(0).Append(child.Length).Build(),
                        child, ArrowBuffer.Empty, 0);
                case "listview":
                    return ArrowArrayFactory.BuildArray(new ArrayData(
                        new ListViewType(field), parentLength, 0, 0,
                        new[]
                        {
                            ArrowBuffer.Empty,
                            parentLength == 0 ? ArrowBuffer.Empty : new ArrowBuffer.Builder<int>().Append(0).Build(),
                            parentLength == 0 ? ArrowBuffer.Empty : new ArrowBuffer.Builder<int>().Append(child.Length).Build(),
                        },
                        new[] { child.Data }));
                case "large_listview":
                    return ArrowArrayFactory.BuildArray(new ArrayData(
                        new LargeListViewType(field), parentLength, 0, 0,
                        new[]
                        {
                            ArrowBuffer.Empty,
                            parentLength == 0 ? ArrowBuffer.Empty : new ArrowBuffer.Builder<long>().Append(0).Build(),
                            parentLength == 0 ? ArrowBuffer.Empty : new ArrowBuffer.Builder<long>().Append(child.Length).Build(),
                        },
                        new[] { child.Data }));
                case "fixed_size_list":
                    return new FixedSizeListArray(
                        new FixedSizeListType(field, 1), parentLength, child, ArrowBuffer.Empty, 0);
                case "struct":
                    return new StructArray(
                        new StructType(new[] { field }), parentLength, new[] { child }, ArrowBuffer.Empty, 0);
                case "map":
                    {
                        var keyBuilder = new StringArray.Builder();
                        for (int i = 0; i < child.Length; i++)
                        {
                            keyBuilder.Append($"k{i}");
                        }
                        var mapType = new MapType(
                            new Field("key", StringType.Default, false),
                            new Field("value", child.Data.DataType, nullable),
                            keySorted: true);
                        var entries = new StructArray(
                            mapType.KeyValueType, child.Length,
                            new IArrowArray[] { keyBuilder.Build(), child },
                            ArrowBuffer.Empty, 0);
                        return new MapArray(
                            mapType, parentLength,
                            parentLength == 0
                                ? new ArrowBuffer.Builder<int>().Append(0).Build()
                                : new ArrowBuffer.Builder<int>().Append(0).Append(child.Length).Build(),
                            entries, ArrowBuffer.Empty, 0);
                    }
                case "sparse_union":
                    return UnionArray.Create(new ArrayData(
                        new UnionType(new[] { field }, new[] { 0 }, UnionMode.Sparse),
                        parentLength, 0, 0,
                        new[] { parentLength == 0 ? ArrowBuffer.Empty : new ArrowBuffer.Builder<byte>().Append(0).Build() },
                        new[] { child.Data }));
                case "dense_union":
                    return UnionArray.Create(new ArrayData(
                        new UnionType(new[] { field }, new[] { 0 }, UnionMode.Dense),
                        parentLength, 0, 0,
                        new[]
                        {
                            parentLength == 0 ? ArrowBuffer.Empty : new ArrowBuffer.Builder<byte>().Append(0).Build(),
                            parentLength == 0 ? ArrowBuffer.Empty : new ArrowBuffer.Builder<int>().Append(0).Build(),
                        },
                        new[] { child.Data }));
                case "ree":
                    {
                        var runEndsBuilder = new Int32Array.Builder();
                        if (parentLength > 0)
                        {
                            runEndsBuilder.Append(parentLength);
                        }
                        var reeType = new RunEndEncodedType(
                            new Field("run_ends", Int32Type.Default, false),
                            new Field("values", child.Data.DataType, nullable));
                        return new RunEndEncodedArray(new ArrayData(
                            reeType, parentLength, 0, 0,
                            System.Array.Empty<ArrowBuffer>(),
                            new[] { runEndsBuilder.Build().Data, child.Data }));
                    }
                case "dictionary":
                    {
                        var indexBuilder = new Int32Array.Builder();
                        for (int i = 0; i < parentLength; i++)
                        {
                            indexBuilder.Append(0);
                        }
                        return new DictionaryArray(
                            new DictionaryType(Int32Type.Default, child.Data.DataType, ordered: false),
                            indexBuilder.Build(), child);
                    }
                default:
                    throw new ArgumentOutOfRangeException(nameof(kind), kind, null);
            }
        }

        private static IArrowType GetDeclaredChildType(IArrowType type) => type switch
        {
            MapType m => m.ValueField.DataType,
            RunEndEncodedType r => r.ValuesDataType,
            DictionaryType d => d.ValueType,
            NestedType n => n.Fields[0].DataType,
            _ => throw new ArgumentOutOfRangeException(nameof(type)),
        };

        private static IArrowType GetActualChildType(ArrayData data) => data.DataType switch
        {
            MapType => data.Children[0].Children[1].DataType,
            RunEndEncodedType => data.Children[1].DataType,
            DictionaryType => data.Dictionary.DataType,
            _ => data.Children[0].DataType,
        };

        public static IEnumerable<object[]> MismatchedStructFields()
        {
            yield return new object[] { new[] { ("a", true) }, new[] { ("b", true) }, "field 0: a vs b" };
            yield return new object[] { new[] { ("a", true), ("b", true) }, new[] { ("b", true), ("a", true) }, "field 0: a vs b" };
            yield return new object[] { new[] { ("a", false) }, new[] { ("a", true) }, "field 0: non-nullable vs nullable" };
            yield return new object[] { new[] { ("a", true) }, new[] { ("a", false) }, "field 0: nullable vs non-nullable" };
            yield return new object[] { new[] { ("a", true) }, new[] { ("a", true), ("b", true) }, "field counts: 1 vs 2" };
            yield return new object[] { new[] { ("a", true), ("b", true) }, new[] { ("a", true) }, "field counts: 2 vs 1" };
        }

        // Regression test for issue 500. Expected: Concatenate throws when struct fields
        // differ in the ways described in the issue, instead of joining children by position
        // under the first input's type.
        [Theory]
        [MemberData(nameof(MismatchedStructFields))]
        public void TestStructFieldMismatchThrows((string, bool)[] first, (string, bool)[] second, string message)
        {
            var a = BuildStructArray(first, 1);
            var b = BuildStructArray(second, 2);

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b }));
            Assert.Contains(message, ex.Message);
        }

        // Regression test for issue 500. Expected: a later mismatched input is rejected
        // even when the first two structs match, so every subsequent input is checked.
        [Fact]
        public void TestStructFieldMismatchThrowsOnThirdInput()
        {
            var a = BuildStructArray(new[] { ("a", true) }, 1);
            var b = BuildStructArray(new[] { ("a", true) }, 2);
            var c = BuildStructArray(new[] { ("b", true) }, 3);

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { a, b, c }));
            Assert.Contains("field 0: a vs b", ex.Message);
        }

        public static IEnumerable<object[]> EmptyNestedMismatchCases()
        {
            string[] kinds = { "list", "large_list", "listview", "large_listview", "fixed_size_list", "map", "ree", "dictionary" };
            (int First, int Second)[] lengths = { (0, 1), (1, 0), (0, 0) };
            foreach (string kind in kinds)
            {
                foreach ((int first, int second) in lengths)
                {
                    yield return new object[] { kind, first, second };
                }
            }
        }

        // Regression test for issue 500 and PR 516 review. Expected: empty nested inputs still
        // pass their child types through recursive validation in either order (empty+non-empty,
        // non-empty+empty, and all-empty), so mismatched child types throw.
        [Theory]
        [MemberData(nameof(EmptyNestedMismatchCases))]
        public void TestEmptyNestedChildMismatchThrows(string kind, int firstLength, int secondLength)
        {
            var first = WrapNested(kind, BuildDecimal128Array(10, 2, firstLength), firstLength);
            var second = WrapNested(kind, BuildDecimal128Array(10, 3, secondLength), secondLength);

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new[] { first, second }));
            Assert.Contains("scale", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        // Regression test for PR 516 review. Expected: Map key type widening updates both
        // MapType.KeyField and the entries struct key field, and empty map inputs with
        // mismatched key scales are rejected.
        [Theory]
        [InlineData(0, 1)]
        [InlineData(1, 1)]
        public void TestMapKeyTypeWideningAndEmptyMismatch(int firstLength, int secondLength)
        {
            static MapArray BuildDecimalKeyMap(int precision, int scale, int length)
            {
                var keys = BuildDecimal128Array(precision, scale, length, 1m);
                var valueBuilder = new Int32Array.Builder();
                for (int i = 0; i < length; i++)
                {
                    valueBuilder.Append(i);
                }
                var mapType = new MapType(
                    new Field("key", keys.Data.DataType, false),
                    new Field("value", Int32Type.Default, true),
                    keySorted: true);
                var entries = new StructArray(
                    mapType.KeyValueType, length,
                    new IArrowArray[] { keys, valueBuilder.Build() },
                    ArrowBuffer.Empty, 0);
                return new MapArray(
                    mapType, length,
                    length == 0
                        ? new ArrowBuffer.Builder<int>().Append(0).Build()
                        : new ArrowBuffer.Builder<int>().Append(0).Append(length).Build(),
                    entries, ArrowBuffer.Empty, 0);
            }

            var widened = (MapArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[]
            {
                BuildDecimalKeyMap(10, 2, firstLength),
                BuildDecimalKeyMap(15, 2, secondLength),
            });
            var widenedType = Assert.IsType<MapType>(widened.Data.DataType);
            Assert.False(widenedType.KeySorted);
            Assert.Equal(15, Assert.IsType<Decimal128Type>(widenedType.KeyField.DataType).Precision);
            Assert.Equal(15, Assert.IsType<Decimal128Type>(((StructType)widened.Data.Children[0].DataType).Fields[0].DataType).Precision);
            Assert.Equal(15, Assert.IsType<Decimal128Type>(widened.Keys.Data.DataType).Precision);

            var ex = Assert.Throws<ArgumentException>(() => ArrowArrayConcatenator.Concatenate(new IArrowArray[]
            {
                BuildDecimalKeyMap(10, 2, 0),
                BuildDecimalKeyMap(10, 3, secondLength),
            }));
            Assert.Contains("scale", ex.Message, StringComparison.OrdinalIgnoreCase);

            var reverseEx = Assert.Throws<ArgumentException>(() => ArrowArrayConcatenator.Concatenate(new IArrowArray[]
            {
                BuildDecimalKeyMap(10, 2, secondLength),
                BuildDecimalKeyMap(10, 3, 0),
            }));
            Assert.Contains("scale", reverseEx.Message, StringComparison.OrdinalIgnoreCase);
        }

        // Regression test for issue 500 and PR 516 review. Expected: mismatched nested struct
        // fields are rejected even when the outer list or map input is empty.
        [Theory]
        [InlineData("list", 0, 1)]
        [InlineData("list", 0, 0)]
        [InlineData("listview", 0, 1)]
        [InlineData("map", 0, 1)]
        [InlineData("map", 1, 1)]
        public void TestNestedStructFieldMismatchThrows(string kind, int firstLength, int secondLength)
        {
            var first = WrapNested(kind, BuildStructArray(new[] { ("a", true) }, 1, firstLength), firstLength);
            var second = WrapNested(kind, BuildStructArray(new[] { ("b", true) }, 2, secondLength), secondLength);

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new[] { first, second }));
            Assert.Contains("field 0: a vs b", ex.Message);
        }

        // Regression test for PR 516 review. Expected: when child concatenation widens a child
        // type (e.g. Decimal128 precision 10 + 15 -> 15), the outer container type is rebuilt
        // to match the child's resolved type while keeping the first input's field name.
        [Theory]
        [InlineData("list", false)]
        [InlineData("list", true)]
        [InlineData("large_list", false)]
        [InlineData("large_list", true)]
        [InlineData("listview", false)]
        [InlineData("listview", true)]
        [InlineData("large_listview", false)]
        [InlineData("large_listview", true)]
        [InlineData("fixed_size_list", false)]
        [InlineData("fixed_size_list", true)]
        [InlineData("struct", false)]
        [InlineData("struct", true)]
        [InlineData("map", false)]
        [InlineData("map", true)]
        [InlineData("sparse_union", false)]
        [InlineData("sparse_union", true)]
        [InlineData("dense_union", false)]
        [InlineData("dense_union", true)]
        [InlineData("ree", false)]
        [InlineData("ree", true)]
        [InlineData("dictionary", false)]
        [InlineData("dictionary", true)]
        public void TestNestedChildTypeWideningUpdatesOuterType(string kind, bool firstEmpty)
        {
            int firstLength = firstEmpty ? 0 : 1;
            var firstChild = BuildDecimal128Array(10, 2, firstLength, 1m);
            var secondChild = BuildDecimal128Array(15, 2, 1, 2m);
            var first = WrapNested(kind, firstChild, firstLength, fieldName: "element");
            var second = WrapNested(kind, secondChild, 1, fieldName: kind is "struct" or "sparse_union" or "dense_union" ? "element" : "item");

            IArrowArray result = ArrowArrayConcatenator.Concatenate(new[] { first, second });

            var declared = Assert.IsType<Decimal128Type>(GetDeclaredChildType(result.Data.DataType));
            var actual = Assert.IsType<Decimal128Type>(GetActualChildType(result.Data));
            Assert.Equal(15, declared.Precision);
            Assert.Equal(2, declared.Scale);
            Assert.Equal(15, actual.Precision);
            Assert.Equal(2, actual.Scale);

            if (result.Data.DataType is ListType listType)
            {
                Assert.Equal("element", listType.ValueField.Name);
            }
            else if (result.Data.DataType is MapType mapType)
            {
                Assert.False(mapType.KeySorted);
                var entriesType = Assert.IsType<StructType>(result.Data.Children[0].DataType);
                Assert.Equal(15, Assert.IsType<Decimal128Type>(entriesType.Fields[1].DataType).Precision);
            }
        }

        // Regression test for PR 516 review. Expected: nested type changes other than decimal
        // precision (map becoming unsorted, dictionary becoming unordered) also update the outer type.
        [Fact]
        public void TestNestedMapAndDictionaryTypeChangesUpdateOuterListType()
        {
            static MapArray BuildSortedMap(int value)
            {
                var mapType = new MapType(StringType.Default, Int32Type.Default, nullable: true, keySorted: true);
                var builder = new MapArray.Builder(mapType);
                builder.Append();
                ((StringArray.Builder)builder.KeyBuilder).Append("k");
                ((Int32Array.Builder)builder.ValueBuilder).Append(value);
                return builder.Build();
            }

            var listOfMaps = (ListArray)ArrowArrayConcatenator.Concatenate(new[]
            {
                WrapNested("list", BuildSortedMap(1), 1),
                WrapNested("list", BuildSortedMap(2), 1),
            });
            Assert.False(Assert.IsType<MapType>(((ListType)listOfMaps.Data.DataType).ValueDataType).KeySorted);

            var dictA = BuildDictionaryArray(new StringArray.Builder().Append("a").Build(), ordered: true, 0);
            var dictB = BuildDictionaryArray(new StringArray.Builder().Append("b").Build(), ordered: true, 0);
            var listOfDicts = (ListArray)ArrowArrayConcatenator.Concatenate(new[]
            {
                WrapNested("list", dictA, 1),
                WrapNested("list", dictB, 1),
            });
            Assert.False(Assert.IsType<DictionaryType>(((ListType)listOfDicts.Data.DataType).ValueDataType).Ordered);
        }

        // Regression test for PR 516 review. Expected: an empty dictionary input widens the
        // resolved value type without appending its unused dictionary entries to the shared dictionary.
        [Fact]
        public void TestDictionaryEmptyInputWideningKeepsSharedEntries()
        {
            var nonEmpty = new DictionaryArray(
                new DictionaryType(Int32Type.Default, new Decimal128Type(10, 2), ordered: true),
                new Int32Array.Builder().Append(0).Build(),
                BuildDecimal128Array(10, 2, 1, 1.25m));
            var empty = new DictionaryArray(
                new DictionaryType(Int32Type.Default, new Decimal128Type(15, 2), ordered: true),
                new Int32Array.Builder().Build(),
                BuildDecimal128Array(15, 2, 1, 9.99m));

            var result = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { nonEmpty, empty });

            var resultType = Assert.IsType<DictionaryType>(result.Data.DataType);
            Assert.True(resultType.Ordered);
            Assert.Equal(15, Assert.IsType<Decimal128Type>(resultType.ValueType).Precision);
            Assert.Equal(15, Assert.IsType<Decimal128Type>(result.Dictionary.Data.DataType).Precision);
            Assert.Equal(1, result.Dictionary.Length);
            Assert.Equal(1.25m, ((Decimal128Array)result.Dictionary).GetValue(0));
        }

        // Regression test for PR 516 review. Expected: a shared sorted-map dictionary retained across
        // inputs or paired with an empty input keeps KeySorted == true and reuses the dictionary
        // buffers without deep-copying; equal-parameter decimal instances also avoid copying.
        [Fact]
        public void TestSharedDictionaryPreservesSortedMapAndAvoidsCopy()
        {
            static MapArray BuildSortedMap(int length, int value)
            {
                var mapType = new MapType(StringType.Default, Int32Type.Default, nullable: true, keySorted: true);
                var builder = new MapArray.Builder(mapType);
                for (int i = 0; i < length; i++)
                {
                    builder.Append();
                    ((StringArray.Builder)builder.KeyBuilder).Append("k");
                    ((Int32Array.Builder)builder.ValueBuilder).Append(value);
                }
                return builder.Build();
            }

            using var sharedMap = BuildSortedMap(1, 7);
            var retainedMap = new MapArray(sharedMap.Data.Retain());
            var dictType = new DictionaryType(Int32Type.Default, sharedMap.Data.DataType, ordered: true);

            using var first = new DictionaryArray(dictType, new Int32Array.Builder().Append(0).Build(), sharedMap);
            using var second = new DictionaryArray(dictType, new Int32Array.Builder().Append(0).Build(), retainedMap);
            using var result = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { first, second });

            Assert.True(Assert.IsType<MapType>(((DictionaryType)result.Data.DataType).ValueType).KeySorted);
            Assert.True(Assert.IsType<MapType>(result.Dictionary.Data.DataType).KeySorted);
            Assert.Equal(1, result.Dictionary.Length);
            Assert.True(result.Dictionary.Data.Children[0].Children[1].Buffers[1].Span == sharedMap.Data.Children[0].Children[1].Buffers[1].Span);

            using var emptyMap = BuildSortedMap(0, 0);
            using var emptyDict = new DictionaryArray(
                new DictionaryType(Int32Type.Default, emptyMap.Data.DataType, ordered: true),
                new Int32Array.Builder().Build(),
                emptyMap);
            using var emptyPlusNonEmpty = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { emptyDict, first });

            Assert.True(Assert.IsType<MapType>(((DictionaryType)emptyPlusNonEmpty.Data.DataType).ValueType).KeySorted);
            Assert.True(Assert.IsType<MapType>(emptyPlusNonEmpty.Dictionary.Data.DataType).KeySorted);
            Assert.True(emptyPlusNonEmpty.Dictionary.Data.Children[0].Children[1].Buffers[1].Span == sharedMap.Data.Children[0].Children[1].Buffers[1].Span);

            using var decDict = BuildDecimal128Array(10, 2, 1, 3.50m);
            using var decEmpty = new DictionaryArray(
                new DictionaryType(Int32Type.Default, new Decimal128Type(10, 2), ordered: false),
                new Int32Array.Builder().Build(),
                BuildDecimal128Array(10, 2, 0));
            using var decNonEmpty = new DictionaryArray(
                new DictionaryType(Int32Type.Default, decDict.Data.DataType, ordered: false),
                new Int32Array.Builder().Append(0).Build(),
                decDict);
            using var decResult = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { decEmpty, decNonEmpty });

            Assert.True(decResult.Dictionary.Data.Buffers[1].Span == decDict.Data.Buffers[1].Span);
            Assert.Equal(3.50m, ((Decimal128Array)decResult.Dictionary).GetValue(0));
        }

        // Regression test for PR 516 review. Expected: zero-length dense-union slices with
        // populated backing children do not pull unused child payloads into concatenation,
        // base-offset accumulation, or shared-dictionary validation.
        [Fact]
        public void TestEmptyDenseUnionWithPopulatedBackingChildren()
        {
            static DenseUnionArray BuildDictDenseUnion(int dictStart, int dictCount)
            {
                var dictType = new DictionaryType(Int8Type.Default, Int32Type.Default, ordered: false);
                var dictChild = new DictionaryArray(
                    dictType,
                    new Int8Array.Builder().Append(0).Build(),
                    new Int32Array.Builder().AppendRange(Enumerable.Range(dictStart, dictCount)).Build());
                var unionType = new UnionType(new[] { new Field("d", dictType, true) }, new[] { 0 }, UnionMode.Dense);
                return new DenseUnionArray(
                    unionType, 1, new IArrowArray[] { dictChild },
                    new ArrowBuffer.Builder<byte>().Append(0).Build(),
                    new ArrowBuffer.Builder<int>().Append(0).Build());
            }

            // 1. Empty list of dense unions backed by a 100-entry int8 dictionary + non-empty list
            // backed by a distinct 100-entry int8 dictionary must not merge to 200 entries and overflow.
            var emptyList = new ListArray(
                new ListType(BuildDictDenseUnion(0, 100).Data.DataType),
                0,
                new ArrowBuffer.Builder<int>().Append(0).Build(),
                BuildDictDenseUnion(0, 100),
                ArrowBuffer.Empty, 0);
            var populatedList = new ListArray(
                new ListType(BuildDictDenseUnion(1000, 100).Data.DataType),
                1,
                new ArrowBuffer.Builder<int>().Append(0).Append(1).Build(),
                BuildDictDenseUnion(1000, 100),
                ArrowBuffer.Empty, 0);

            var joinedList = (ListArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { emptyList, populatedList });
            var joinedUnion = Assert.IsType<DenseUnionArray>(joinedList.Values);
            Assert.Equal(1, joinedUnion.Length);
            Assert.Equal(new[] { 0 }, joinedUnion.ValueOffsets.ToArray());
            var joinedDict = Assert.IsType<DictionaryArray>(joinedUnion.Fields[0]);
            Assert.Equal(100, joinedDict.Dictionary.Length);
            Assert.Equal(1000, ((Int32Array)joinedDict.Dictionary).GetValue(((Int8Array)joinedDict.Indices).GetValue(0).Value));

            // 2. Empty dense-union slice between two non-empty inputs must not contribute child
            // elements or inflate subsequent dense-union offsets.
            static DenseUnionArray BuildIntDenseUnion(params int[] values)
            {
                var unionType = new UnionType(new[] { new Field("v", Int32Type.Default, true) }, new[] { 0 }, UnionMode.Dense);
                return new DenseUnionArray(
                    unionType, 1,
                    new IArrowArray[] { new Int32Array.Builder().AppendRange(values).Build() },
                    new ArrowBuffer.Builder<byte>().Append(0).Build(),
                    new ArrowBuffer.Builder<int>().Append(0).Build());
            }

            var firstUnion = BuildIntDenseUnion(10);
            var emptyUnionSlice = ArrowArrayFactory.Slice(BuildIntDenseUnion(99, 98, 97), 0, 0);
            var secondUnion = BuildIntDenseUnion(20);
            var combinedUnion = (DenseUnionArray)ArrowArrayConcatenator.Concatenate(
                new IArrowArray[] { firstUnion, emptyUnionSlice, secondUnion });
            Assert.Equal(2, combinedUnion.Length);
            Assert.Equal(new[] { 0, 1 }, combinedUnion.ValueOffsets.ToArray());
            Assert.Equal(new[] { 10, 20 }, ((Int32Array)combinedUnion.Fields[0]).Values.ToArray());

            // 3. Shared dense-union dictionaries (retained across inputs or paired with an empty
            // input) must keep the shared dictionary without copying its backing child payload.
            const int backingCount = 1000;
            var unionDict = BuildIntDenseUnion(Enumerable.Range(42, backingCount).ToArray());
            var retainedUnionDict = UnionArray.Create(unionDict.Data.Retain());
            var outerDictType = new DictionaryType(Int32Type.Default, unionDict.Data.DataType, ordered: false);
            using var dictFirst = new DictionaryArray(outerDictType, new Int32Array.Builder().Append(0).Build(), unionDict);
            using var dictSecond = new DictionaryArray(outerDictType, new Int32Array.Builder().Append(0).Build(), retainedUnionDict);
            using var dictEmpty = new DictionaryArray(
                outerDictType,
                new Int32Array.Builder().Build(),
                BuildIntDenseUnion(Enumerable.Range(5000, backingCount).ToArray()));

            foreach (IArrowArray[] inputs in new[] { new IArrowArray[] { dictFirst, dictSecond }, new IArrowArray[] { dictEmpty, dictFirst } })
            {
                var allocator = new GarbageMemoryAllocator();
                using (var dictResult = (DictionaryArray)ArrowArrayConcatenator.Concatenate(inputs, allocator))
                {
                    Assert.True(dictResult.Dictionary.Data.Children[0].Buffers[1].Span == unionDict.Data.Children[0].Buffers[1].Span);
                    Assert.True(
                        allocator.Statistics.BytesAllocated < backingCount * sizeof(int),
                        $"Validation should not copy the dense-union backing child (allocated {allocator.Statistics.BytesAllocated} bytes)");
                    Assert.Equal(42, ((Int32Array)((DenseUnionArray)dictResult.Dictionary).Fields[0]).GetValue(0));
                }
                Assert.Equal(0, allocator.Outstanding);
            }
        }

        // Regression test for issue 500 and PR 516 review (aligned with Arrow C++).
        // Expected: all container types with fields reject nullability mismatches.
        [Theory]
        [InlineData("list")]
        [InlineData("large_list")]
        [InlineData("listview")]
        [InlineData("large_listview")]
        [InlineData("fixed_size_list")]
        [InlineData("map")]
        [InlineData("ree")]
        [InlineData("sparse_union")]
        [InlineData("dense_union")]
        public void TestNestedFieldNullabilityMismatchThrows(string kind)
        {
            var nonNullChild = new Int32Array.Builder().Append(1).Build();
            var nullableChild = new Int32Array.Builder().AppendNull().Build();
            var first = WrapNested(kind, nonNullChild, 1, nullable: false);
            var second = WrapNested(kind, nullableChild, 1, nullable: true);

            var ex = Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new[] { first, second }));
            Assert.Contains("nullability", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        // Regression test for PR 516 review. Expected: Map key/entries nullability and
        // RunEndEncoded run-ends nullability mismatches are also rejected.
        [Fact]
        public void TestMapAndRunEndEncodedAuxiliaryFieldNullabilityMismatchThrows()
        {
            static MapArray BuildMap(bool entriesNullable, bool keyNullable)
            {
                var entriesStruct = new StructType(new[]
                {
                    new Field("key", StringType.Default, keyNullable),
                    new Field("value", Int32Type.Default, true),
                });
                var mapType = new MapType(new Field("entries", entriesStruct, entriesNullable));
                var entries = new StructArray(
                    entriesStruct, 1,
                    new IArrowArray[]
                    {
                        new StringArray.Builder().Append("k").Build(),
                        new Int32Array.Builder().Append(1).Build(),
                    },
                    ArrowBuffer.Empty, 0);
                return new MapArray(
                    mapType, 1,
                    new ArrowBuffer.Builder<int>().Append(0).Append(1).Build(),
                    entries, ArrowBuffer.Empty, 0);
            }

            Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[]
                {
                    BuildMap(entriesNullable: false, keyNullable: false),
                    BuildMap(entriesNullable: false, keyNullable: true),
                }));
            Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[]
                {
                    BuildMap(entriesNullable: false, keyNullable: false),
                    BuildMap(entriesNullable: true, keyNullable: false),
                }));

            static RunEndEncodedArray BuildRee(bool runEndsNullable) => new RunEndEncodedArray(new ArrayData(
                new RunEndEncodedType(
                    new Field("run_ends", Int32Type.Default, runEndsNullable),
                    new Field("values", Int32Type.Default, true)),
                1, 0, 0,
                System.Array.Empty<ArrowBuffer>(),
                new[]
                {
                    new Int32Array.Builder().Append(1).Build().Data,
                    new Int32Array.Builder().Append(42).Build().Data,
                }));

            Assert.Throws<ArgumentException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { BuildRee(false), BuildRee(true) }));
        }

        // Regression test for issue 500 (unions follow the same pattern as structs).
        // Expected: unions differing in mode, field count, field name, or type ids throw.
        [Fact]
        public void TestUnionMismatchThrows()
        {
            static UnionArray BuildUnion(UnionMode mode, string[] names, int[] typeIds)
            {
                var fields = names.Select(n => new Field(n, Int32Type.Default, true)).ToArray();
                var children = names.Select(_ => new Int32Array.Builder().Append(1).Build().Data).ToArray();
                ArrowBuffer[] buffers = mode == UnionMode.Sparse
                    ? new[] { new ArrowBuffer.Builder<byte>().Append((byte)typeIds[0]).Build() }
                    : new[]
                    {
                        new ArrowBuffer.Builder<byte>().Append((byte)typeIds[0]).Build(),
                        new ArrowBuffer.Builder<int>().Append(0).Build(),
                    };
                return UnionArray.Create(new ArrayData(new UnionType(fields, typeIds, mode), 1, 0, 0, buffers, children));
            }

            var modeEx = Assert.Throws<ArgumentException>(() => ArrowArrayConcatenator.Concatenate(new IArrowArray[]
            {
                BuildUnion(UnionMode.Sparse, new[] { "a" }, new[] { 0 }),
                BuildUnion(UnionMode.Dense, new[] { "a" }, new[] { 0 }),
            }));
            Assert.Contains("mode", modeEx.Message, StringComparison.OrdinalIgnoreCase);

            var nameEx = Assert.Throws<ArgumentException>(() => ArrowArrayConcatenator.Concatenate(new IArrowArray[]
            {
                BuildUnion(UnionMode.Sparse, new[] { "a" }, new[] { 0 }),
                BuildUnion(UnionMode.Sparse, new[] { "b" }, new[] { 0 }),
            }));
            Assert.Contains("field 0: a vs b", nameEx.Message);

            var countEx = Assert.Throws<ArgumentException>(() => ArrowArrayConcatenator.Concatenate(new IArrowArray[]
            {
                BuildUnion(UnionMode.Sparse, new[] { "a" }, new[] { 0 }),
                BuildUnion(UnionMode.Sparse, new[] { "a", "b" }, new[] { 0, 1 }),
            }));
            Assert.Contains("field counts", countEx.Message, StringComparison.OrdinalIgnoreCase);

            var typeIdEx = Assert.Throws<ArgumentException>(() => ArrowArrayConcatenator.Concatenate(new IArrowArray[]
            {
                BuildUnion(UnionMode.Sparse, new[] { "a", "b" }, new[] { 0, 1 }),
                BuildUnion(UnionMode.Sparse, new[] { "a", "b" }, new[] { 1, 0 }),
            }));
            Assert.Contains("type ids", typeIdEx.Message, StringComparison.OrdinalIgnoreCase);
        }

        private sealed class FailingMemoryAllocator : GarbageMemoryAllocator
        {
            private int _remaining;

            public FailingMemoryAllocator(int failAfter) => _remaining = failAfter;

            protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
            {
                if (_remaining-- == 0)
                {
                    throw new OutOfMemoryException("Injected allocation failure");
                }
                return base.AllocateInternal(length, out bytesAllocated);
            }
        }

        // Regression test for PR 516 review. Expected: when nested concatenation throws partway
        // through (validation error, dense-union offset overflow, or parent buffer allocation
        // failure), every child ArrayData and parent buffer allocated so far is disposed.
        [Fact]
        public void TestNestedConcatenationExceptionPathsDoNotLeakAllocatorMemory()
        {
            var allocator = new GarbageMemoryAllocator();

            // 1. Map: keys concatenate first, then values fail validation.
            var mapA = WrapNested("map", BuildStructArray(new[] { ("a", true) }, 1), 1);
            var mapB = WrapNested("map", BuildStructArray(new[] { ("b", true) }, 2), 1);
            Assert.Throws<ArgumentException>(() => ArrowArrayConcatenator.Concatenate(new[] { mapA, mapB }, allocator));
            Assert.Equal(0, allocator.Outstanding);

            // 2. Dense union: children and type buffer allocate, then offset buffer overflows.
            var unionType = new UnionType(new[] { new Field("a", Int32Type.Default, true) }, new[] { 0 }, UnionMode.Dense);
            var denseFirst = new ArrayData(
                unionType, 1, 0, 0,
                new[] { new ArrowBuffer.Builder<byte>().Append(0).Build(), new ArrowBuffer.Builder<int>().Append(0).Build() },
                new[] { new Int32Array.Builder().Append(1).Build().Data });
            var denseOverflow = new ArrayData(
                unionType, 1, 0, 0,
                new[] { new ArrowBuffer.Builder<byte>().Append(0).Build(), new ArrowBuffer.Builder<int>().Append(int.MaxValue).Build() },
                new[] { new Int32Array.Builder().Append(2).Build().Data });
            Assert.Throws<OverflowException>(() => ArrayDataConcatenator.Concatenate(new[] { denseFirst, denseOverflow }, allocator));
            Assert.Equal(0, allocator.Outstanding);

            // 3. Shared dictionary: empty input widens dictionary via allocator, then validity fails.
            var sharedDictA = new ArrayData(
                new DictionaryType(Int32Type.Default, new Decimal128Type(10, 2), ordered: false),
                length: 2, nullCount: 1, offset: 0,
                new[] { ArrowBuffer.Empty, new ArrowBuffer.Builder<int>().Append(0).Append(0).Build() },
                children: null,
                dictionary: BuildDecimal128Array(10, 2, 1, 1.25m).Data);
            var sharedDictEmpty = new ArrayData(
                new DictionaryType(Int32Type.Default, new Decimal128Type(15, 2), ordered: false),
                length: 0, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, ArrowBuffer.Empty },
                children: null,
                dictionary: BuildDecimal128Array(15, 2, 0).Data);
            Assert.Throws<Exception>(() => ArrayDataConcatenator.Concatenate(new[] { sharedDictA, sharedDictEmpty }, allocator));
            Assert.Equal(0, allocator.Outstanding);

            // 4. Parent buffer allocation failures across all nested containers
            // (using fixed-width map keys so failures isolate nested container cleanup rather than
            // pre-existing leaf string concatenation; plus a nullable list so validityBuffer allocates
            // before offsetBuffer fails).
            static MapArray BuildIntKeyMap(int precision, decimal value)
            {
                var keys = new Int32Array.Builder().Append(1).Build();
                var values = BuildDecimal128Array(precision, 2, 1, value);
                var mapType = new MapType(new Field("key", Int32Type.Default, false), new Field("value", values.Data.DataType, true));
                var entries = new StructArray(mapType.KeyValueType, 1, new IArrowArray[] { keys, values }, ArrowBuffer.Empty, 0);
                return new MapArray(mapType, 1, new ArrowBuffer.Builder<int>().Append(0).Append(1).Build(), entries, ArrowBuffer.Empty, 0);
            }

            string[] kinds = { "list", "large_list", "listview", "large_listview", "fixed_size_list", "struct", "map", "sparse_union", "dense_union", "ree", "dictionary" };
            foreach (string kind in kinds)
            {
                IArrowArray first = kind == "map" ? BuildIntKeyMap(10, 1m) : WrapNested(kind, BuildDecimal128Array(10, 2, 1, 1m), 1);
                IArrowArray second = kind == "map" ? BuildIntKeyMap(15, 2m) : WrapNested(kind, BuildDecimal128Array(15, 2, 1, 2m), 1);
                for (int failAfter = 0; failAfter < 12; failAfter++)
                {
                    var failing = new FailingMemoryAllocator(failAfter);
                    try
                    {
                        using (IArrowArray result = ArrowArrayConcatenator.Concatenate(new[] { first, second }, failing))
                        {
                        }
                        Assert.Equal(0, failing.Outstanding);
                        break;
                    }
                    catch (OutOfMemoryException)
                    {
                        Assert.True(failing.Outstanding == 0, $"{kind} failAfter={failAfter} leaked {failing.Outstanding}");
                    }
                }
            }

            var nullableListBuilder = new ListArray.Builder(Int32Type.Default);
            nullableListBuilder.AppendNull();
            var nullableList = nullableListBuilder.Build();
            for (int failAfter = 0; failAfter < 6; failAfter++)
            {
                var failing = new FailingMemoryAllocator(failAfter);
                try
                {
                    using (IArrowArray result = ArrowArrayConcatenator.Concatenate(new IArrowArray[] { nullableList, nullableList }, failing))
                    {
                    }
                    Assert.Equal(0, failing.Outstanding);
                    break;
                }
                catch (OutOfMemoryException)
                {
                    Assert.Equal(0, failing.Outstanding);
                }
            }
        }

        // Regression test for PR 516 review. Expected: lists differing only in item field name
        // keep the first input's field name, and maps whose entries structs use non-default field
        // names still concatenate without needing a struct-check bypass flag.
        [Fact]
        public void TestListAndMapCustomFieldNamesStillConcatenate()
        {
            var firstList = WrapNested("list", new Int32Array.Builder().Append(1).Build(), 1, fieldName: "element");
            var secondList = WrapNested("list", new Int32Array.Builder().Append(2).Build(), 1, fieldName: "item");
            var joinedList = (ListArray)ArrowArrayConcatenator.Concatenate(new[] { firstList, secondList });
            Assert.Equal("element", ((ListType)joinedList.Data.DataType).ValueField.Name);
            Assert.Equal(2, joinedList.Length);

            static MapArray BuildMapWithEntriesNames(string keyName, string valueName, int value)
            {
                var entriesType = new StructType(new[]
                {
                    new Field(keyName, StringType.Default, false),
                    new Field(valueName, Int32Type.Default, true),
                });
                var entries = new StructArray(
                    entriesType, 1,
                    new IArrowArray[]
                    {
                        new StringArray.Builder().Append("k").Build(),
                        new Int32Array.Builder().Append(value).Build(),
                    },
                    ArrowBuffer.Empty, 0);
                return new MapArray(
                    new MapType(StringType.Default, Int32Type.Default, nullable: true),
                    1,
                    new ArrowBuffer.Builder<int>().Append(0).Append(1).Build(),
                    entries, ArrowBuffer.Empty, 0);
            }

            var joinedMap = (MapArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[]
            {
                BuildMapWithEntriesNames("key", "value", 1),
                BuildMapWithEntriesNames("k", "v", 2),
            });
            Assert.Equal(2, joinedMap.Length);
            var values = Assert.IsType<Int32Array>(joinedMap.Values);
            Assert.Equal(1, values.GetValue(0));
            Assert.Equal(2, values.GetValue(1));
        }

        [Fact]
        public void TestNullArrays()
        {
            var result = ArrowArrayConcatenator.Concatenate(new IArrowArray[] { new NullArray(3), new NullArray(0), new NullArray(2) });

            var nullArray = Assert.IsType<NullArray>(result);
            Assert.Equal(5, nullArray.Length);
            Assert.Equal(5, nullArray.NullCount);
        }

        [Fact]
        public void TestStructWithNullField()
        {
            var type = new StructType(new[] { new Field("n", NullType.Default, true) });
            StructArray Build(int length) => new StructArray(type, length, new IArrowArray[] { new NullArray(length) }, ArrowBuffer.Empty, 0);

            var result = (StructArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { Build(3), Build(2) });

            Assert.Equal(5, result.Length);
            var field = Assert.IsType<NullArray>(result.Fields[0]);
            Assert.Equal(5, field.Length);
        }

        [Fact]
        public void TestDictionaryArraysWithSharedDictionary()
        {
            var dictionary = new StringArray.Builder().AppendRange(new[] { "a", "b" }).Build();
            var first = BuildDictionaryArray(dictionary, 0, 1);
            var second = BuildDictionaryArray(dictionary, 1, 0);

            var result = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { first, second });
            first.Dispose();
            second.Dispose();

            Assert.Equal(2, result.Dictionary.Length);
            Assert.Equal(new[] { "a", "b", "b", "a" }, DictionaryStrings(result));
            result.Dispose();
        }

        [Fact]
        public void TestDictionaryArraysWithDifferentDictionaries()
        {
            var first = BuildDictionaryArray(new StringArray.Builder().AppendRange(new[] { "a", "b" }).Build(), 0, 1, null);
            var second = BuildDictionaryArray(new StringArray.Builder().AppendRange(new[] { "x", "y", "z" }).Build(), 2, null, 0);
            var third = BuildDictionaryArray(new StringArray.Builder().AppendRange(new[] { "q" }).Build(), 0);

            var result = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { first, second, third });
            first.Dispose();
            second.Dispose();
            third.Dispose();

            Assert.Equal(6, result.Dictionary.Length);
            Assert.Equal(2, result.NullCount);
            Assert.Equal(new[] { "a", "b", null, "z", null, "x", "q" }, DictionaryStrings(result));
            result.Dispose();
        }

        [Fact]
        public void TestSlicedDictionaryArrays()
        {
            var first = BuildDictionaryArray(new StringArray.Builder().AppendRange(new[] { "a", "b", "c" }).Build(), 0, 1, 2, 0);
            var second = BuildDictionaryArray(new StringArray.Builder().AppendRange(new[] { "x", "y" }).Build(), 1, 0, 1);

            var result = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[]
            {
                ArrowArrayFactory.Slice(first, 1, 2),
                ArrowArrayFactory.Slice(second, 1, 2),
            });

            Assert.Equal(new[] { "b", "c", "x", "y" }, DictionaryStrings(result));
        }

        [Fact]
        public void TestDictionaryArraysSkipEmptyInputDictionaries()
        {
            var dictionary = new StringArray.Builder().AppendRange(new[] { "a", "b" }).Build();
            var empty = BuildDictionaryArray(new StringArray.Builder().AppendRange(new[] { "x" }).Build());

            var result = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[]
            {
                BuildDictionaryArray(dictionary, 1), empty, BuildDictionaryArray(dictionary, 0),
            });

            Assert.Equal(2, result.Dictionary.Length);
            Assert.Equal(new[] { "b", "a" }, DictionaryStrings(result));
        }

        [Fact]
        public void TestDictionaryArraysIndexOverflowThrows()
        {
            var type = new DictionaryType(Int8Type.Default, Int32Type.Default, false);
            DictionaryArray Build(int dictionaryLength) => new DictionaryArray(
                type,
                new Int8Array.Builder().Append(0).Build(),
                new Int32Array.Builder().AppendRange(Enumerable.Range(0, dictionaryLength)).Build());

            Assert.Throws<OverflowException>(() =>
                ArrowArrayConcatenator.Concatenate(new IArrowArray[] { Build(100), Build(29) }));

            var result = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { Build(100), Build(28) });
            Assert.Equal(128, result.Dictionary.Length);
            Assert.Equal((sbyte)100, ((Int8Array)result.Indices).GetValue(1));
        }

        [Fact]
        public void TestDictionaryArraysSharingMemoryKeepDictionary()
        {
            var dictionary = new StringArray.Builder().AppendRange(new[] { "a", "b" }).Build();
            var first = BuildDictionaryArray(dictionary, 0, 1);
            // A distinct ArrayData over the same memory, as after Retain.
            var second = BuildDictionaryArray(new StringArray(dictionary.Data.Retain()), 1, 0);
            Assert.NotSame(first.Data.Dictionary, second.Data.Dictionary);

            var result = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { first, second });
            first.Dispose();
            second.Dispose();

            Assert.Equal(2, result.Dictionary.Length);
            Assert.Equal(new[] { "a", "b", "b", "a" }, DictionaryStrings(result));
            result.Dispose();
        }

        [Fact]
        public void TestCombinedDictionariesAreNotOrdered()
        {
            var first = BuildDictionaryArray(new StringArray.Builder().AppendRange(new[] { "a", "b" }).Build(), ordered: true, 0, 1);
            var second = BuildDictionaryArray(new StringArray.Builder().AppendRange(new[] { "c", "d" }).Build(), ordered: true, 1, 0);

            var result = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { first, second });

            Assert.False(((DictionaryType)result.Data.DataType).Ordered);
            Assert.Equal(new[] { "a", "b", "d", "c" }, DictionaryStrings(result));
        }

        [Theory]
        [InlineData(true, true, true)]
        [InlineData(true, false, false)]
        [InlineData(false, true, false)]
        [InlineData(false, false, false)]
        public void TestSharedDictionaryOrderedOnlyIfAllInputsOrdered(bool firstOrdered, bool secondOrdered, bool expected)
        {
            var dictionary = new StringArray.Builder().AppendRange(new[] { "a", "b" }).Build();
            var first = BuildDictionaryArray(dictionary, firstOrdered, 0, 1);
            var second = BuildDictionaryArray(dictionary, secondOrdered, 1, 0);

            var result = (DictionaryArray)ArrowArrayConcatenator.Concatenate(new IArrowArray[] { first, second });

            Assert.Equal(2, result.Dictionary.Length);
            Assert.Equal(expected, ((DictionaryType)result.Data.DataType).Ordered);
        }

        [Fact]
        public void TestArrayDataConcatenatorKeepsDictionary()
        {
            var dictionary = new StringArray.Builder().AppendRange(new[] { "a", "b" }).Build();

            var data = ArrayDataConcatenator.Concatenate(new[]
            {
                BuildDictionaryArray(dictionary, 0, 1).Data,
                BuildDictionaryArray(dictionary, 1, 0).Data,
            });

            Assert.Equal(4, data.Length);
            Assert.NotNull(data.Dictionary);
        }

        private static DictionaryArray BuildDictionaryArray(StringArray dictionary, params int?[] indices) =>
            BuildDictionaryArray(dictionary, false, indices);

        private static DictionaryArray BuildDictionaryArray(StringArray dictionary, bool ordered, params int?[] indices)
        {
            var builder = new Int32Array.Builder();
            foreach (int? index in indices)
            {
                builder.Append(index);
            }

            return new DictionaryArray(
                new DictionaryType(Int32Type.Default, StringType.Default, ordered),
                builder.Build(),
                dictionary);
        }

        private static string[] DictionaryStrings(DictionaryArray array)
        {
            var indices = (Int32Array)array.Indices;
            var dictionary = (StringArray)array.Dictionary;
            var values = new string[array.Length];
            for (int i = 0; i < array.Length; i++)
            {
                int? index = indices.GetValue(i);
                values[i] = index.HasValue ? dictionary.GetString(index.Value) : null;
            }
            return values;
        }

        private static FixedSizeListArray BuildFixedSizeListArray(int listSize, int[] flatValues)
        {
            var type = new FixedSizeListType(Int32Type.Default, listSize);
            var builder = new FixedSizeListArray.Builder(type);
            int listCount = flatValues.Length / listSize;
            var valueBuilder = (Int32Array.Builder)builder.ValueBuilder;
            for (int i = 0; i < listCount; i++)
            {
                builder.Append();
                for (int j = 0; j < listSize; j++)
                {
                    valueBuilder.Append(flatValues[i * listSize + j]);
                }
            }
            return builder.Build();
        }

        private static FixedSizeBinaryArray BuildFixedSizeBinaryArray(int byteWidth, byte[] singleValue)
        {
            var validityBuffer = new ArrowBuffer.BitmapBuilder().Append(true).Build();
            var dataBuffer = new ArrowBuffer.Builder<byte>().Append(singleValue).Build();
            var arrayData = new ArrayData(
                new FixedSizeBinaryType(byteWidth), 1, 0, 0,
                new[] { validityBuffer, dataBuffer });
            return new FixedSizeBinaryArray(arrayData);
        }
    }
}
