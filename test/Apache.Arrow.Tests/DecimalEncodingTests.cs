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
using System.Globalization;
using System.Numerics;
using Apache.Arrow.Types;
using Xunit;

namespace Apache.Arrow.Tests
{
    public class DecimalEncodingTests
    {
        [Theory]
        [InlineData(false, 4)]
        [InlineData(true, 4)]
        [InlineData(false, 13)]
        [InlineData(true, 13)]
        public void Decimal128EncodesAllMantissaWords(
            bool negative, int scale)
        {
            decimal value = new decimal(
                unchecked((int)0x89ABCDEF),
                unchecked((int)0xFEDCBA98),
                unchecked((int)0x87654321),
                negative,
                4);

            BigInteger expected = BigInteger.Parse(
                "41902894859324327067952860655",
                CultureInfo.InvariantCulture);

            expected *= BigInteger.Pow(10, scale - 4);

            if (negative)
            {
                expected = -expected;
            }

            var bytes = new byte[16];

            DecimalUtility.GetBytes(
                value, 38, scale, 16, bytes);

            Assert.Equal(expected, new BigInteger(bytes));
        }

        [Theory]
        [InlineData(4, 9)]
        [InlineData(8, 18)]
        [InlineData(16, 38)]
        [InlineData(32, 76)]
        public void DecimalEncodingAtMaximumScale(
            int byteWidth, int precision)
        {
            BigInteger expected =
                BigInteger.Pow(10, precision - 1);

            var positive = new byte[byteWidth];
            var negative = new byte[byteWidth];

            DecimalUtility.GetBytes(
                0.1m, precision, precision,
                byteWidth, positive);

            DecimalUtility.GetBytes(
                -0.1m, precision, precision,
                byteWidth, negative);

            Assert.Equal(
                expected, new BigInteger(positive));

            Assert.Equal(
                -expected, new BigInteger(negative));
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void Decimal128RescalingChecksOverflow(
            bool negative)
        {
            decimal value = negative
                ? decimal.MinValue
                : decimal.MaxValue;

            var bytes = new byte[16];

            BigInteger expected =
                (BigInteger)value * BigInteger.Pow(10, 9);

            DecimalUtility.GetBytes(
                value, 38, 9, 16, bytes);

            Assert.Equal(expected, new BigInteger(bytes));

            // Preserve the existing framework-specific overflow behavior.
#if NETCOREAPP
            Assert.Throws<OverflowException>(() =>
#else
            Assert.Throws<ArgumentException>(() =>
#endif
                DecimalUtility.GetBytes(
                    value, 38, 10, 16, new byte[16]));
        }

        [Theory]
        [InlineData(16, 38)]
        [InlineData(32, 76)]
        public void DecimalEncodingNormalizesNegativeZero(
            int byteWidth, int scale)
        {
            decimal value = new decimal(
                0, 0, 0, true, 0);

            var bytes = new byte[byteWidth];

            DecimalUtility.GetBytes(
                value, scale, scale, byteWidth, bytes);

            Assert.All(bytes, b => Assert.Equal((byte)0, b));
        }

        [Fact]
        public void Decimal128SetOverwritesPreviousNegativeValue()
        {
            var builder = new Decimal128Array.Builder(
                new Decimal128Type(38, 4))
                .Resize(2);

            builder.Set(0, -123456789.1234m);
            builder.Set(1, -123456789.1234m);

            builder.Set(0, 1.2345m);
            builder.Set(1, new decimal(0, 0, 0, true, 4));

            var array = builder.Build();

            var bytes = array.Data.Buffers[1].Span;

            Assert.Equal(
                new BigInteger(12345),
                new BigInteger(bytes.Slice(0, 16).ToArray()));

            Assert.Equal(
                BigInteger.Zero,
                new BigInteger(bytes.Slice(16, 16).ToArray()));

            Assert.Equal(1.2345m, array.GetValue(0));
            Assert.Equal(0m, array.GetValue(1));
        }
    }
}
