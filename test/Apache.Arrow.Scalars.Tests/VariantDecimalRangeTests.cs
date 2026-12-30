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
using System.Data.SqlTypes;
using System.Globalization;
using System.IO;
using Apache.Arrow.Scalars.Variant;
using Xunit;

namespace Apache.Arrow.Scalars.Tests
{
    /// <summary>
    /// A Decimal4 holds at most 9 digits with a scale of at most 9, and a Decimal8 at most 18
    /// digits with a scale of at most 18. Spark's <c>VariantUtil.checkDecimal</c> rejects
    /// anything else as a malformed variant.
    /// </summary>
    public class VariantDecimalRangeTests
    {
        private static readonly byte[] s_metadata = { 0x01, 0x00 };
        private static readonly VariantBuilder s_builder = new VariantBuilder();

        // Decimals are not valid attribute arguments, so the cases are strings.
        private static decimal D(string s) => decimal.Parse(s, NumberStyles.Float, CultureInfo.InvariantCulture);

        // ---------------------------------------------------------------
        // Decimal4
        // ---------------------------------------------------------------

        [Theory]
        [InlineData("1.8999999999999999111821580300")] // the issue's first row: scale 28
        [InlineData("12345678901")]                    // the issue's second row: 11 digits
        [InlineData("0.0000000001")]                   // the issue's fourth row: scale 10
        [InlineData("1000000000")]                     // 10 digits
        [InlineData("-1000000000")]
        [InlineData("3000000000")]                     // fits 32 unsigned bits but not an int
        [InlineData("1.000000000")]                    // 10 digits counting trailing zeros
        [InlineData("0.0000000000")]                   // zero, but with a scale of 10
        public void Decimal4_OutOfRange_IsRefused(string text)
        {
            decimal value = D(text);
            Assert.Throws<ArgumentOutOfRangeException>("value", () => VariantValue.FromDecimal4(value));
            Assert.Throws<ArgumentOutOfRangeException>("value", () => Write(w => w.WriteDecimal4(value)));
        }

        [Theory]
        [InlineData("0")]
        [InlineData("123.45")]
        [InlineData("999999999")]                      // 9 digits
        [InlineData("-999999999")]
        [InlineData("0.999999999")]                    // scale 9
        [InlineData("-0.999999999")]
        [InlineData("0.000000001")]
        [InlineData("1.00000000")]                     // 9 digits counting trailing zeros
        public void Decimal4_InRange_RoundTrips(string text)
        {
            decimal value = D(text);
            (byte[] metadata, byte[] encoded) = s_builder.Encode(VariantValue.FromDecimal4(value));
            VariantReader reader = new VariantReader(metadata, encoded);

            Assert.Equal(VariantPrimitiveType.Decimal4, reader.PrimitiveType);
            AssertSameDecimal(value, reader.GetDecimal4());
            AssertSameDecimal(value, reader.ToVariantValue().AsDecimal());
            AssertSameDecimal(value, Read(Write(w => w.WriteDecimal4(value))).GetDecimal4());
        }

        // ---------------------------------------------------------------
        // Decimal8
        // ---------------------------------------------------------------

        [Theory]
        [InlineData("1.2345678901234567890")]          // the issue's third row: 20 digits, scale 19
        [InlineData("1000000000000000000")]            // 19 digits
        [InlineData("-1000000000000000000")]
        [InlineData("12345678901234567890")]           // fits 64 unsigned bits but not a long
        [InlineData("0.0000000000000000001")]          // scale 19
        [InlineData("1.8999999999999999111821580300")] // scale 28
        [InlineData("79228162514264337593543950335")]  // needs all 96 bits
        public void Decimal8_OutOfRange_IsRefused(string text)
        {
            decimal value = D(text);
            Assert.Throws<ArgumentOutOfRangeException>("value", () => VariantValue.FromDecimal8(value));
            Assert.Throws<ArgumentOutOfRangeException>("value", () => Write(w => w.WriteDecimal8(value)));
        }

        [Theory]
        [InlineData("0")]
        [InlineData("12345678901")]
        [InlineData("0.0000000001")]
        [InlineData("999999999999999999")]             // 18 digits
        [InlineData("-999999999999999999")]
        [InlineData("0.999999999999999999")]           // scale 18
        [InlineData("-0.999999999999999999")]
        [InlineData("0.000000000000000001")]
        public void Decimal8_InRange_RoundTrips(string text)
        {
            decimal value = D(text);
            (byte[] metadata, byte[] encoded) = s_builder.Encode(VariantValue.FromDecimal8(value));
            VariantReader reader = new VariantReader(metadata, encoded);

            Assert.Equal(VariantPrimitiveType.Decimal8, reader.PrimitiveType);
            AssertSameDecimal(value, reader.GetDecimal8());
            AssertSameDecimal(value, reader.ToVariantValue().AsDecimal());
            AssertSameDecimal(value, Read(Write(w => w.WriteDecimal8(value))).GetDecimal8());
        }

        // ---------------------------------------------------------------
        // FromDecimal / FromSqlDecimal choose the width by digits and scale
        // ---------------------------------------------------------------

        [Theory]
        [InlineData("0", VariantPrimitiveType.Decimal4)]
        [InlineData("999999999", VariantPrimitiveType.Decimal4)]
        [InlineData("-999999999", VariantPrimitiveType.Decimal4)]
        [InlineData("0.000000001", VariantPrimitiveType.Decimal4)]
        [InlineData("0.0000000001", VariantPrimitiveType.Decimal8)]    // the issue's fourth row
        [InlineData("1000000000", VariantPrimitiveType.Decimal8)]
        [InlineData("3000000000", VariantPrimitiveType.Decimal8)]
        [InlineData("-3000000000", VariantPrimitiveType.Decimal8)]
        [InlineData("1.000000000", VariantPrimitiveType.Decimal8)]
        [InlineData("12345678901", VariantPrimitiveType.Decimal8)]
        [InlineData("999999999999999999", VariantPrimitiveType.Decimal8)]
        [InlineData("0.000000000000000001", VariantPrimitiveType.Decimal8)]
        [InlineData("1000000000000000000", VariantPrimitiveType.Decimal16)]
        [InlineData("12345678901234567890", VariantPrimitiveType.Decimal16)]
        [InlineData("0.0000000000000000001", VariantPrimitiveType.Decimal16)]
        [InlineData("1.2345678901234567890", VariantPrimitiveType.Decimal16)]
        [InlineData("1.8999999999999999111821580300", VariantPrimitiveType.Decimal16)]
        [InlineData("79228162514264337593543950335", VariantPrimitiveType.Decimal16)]
        public void FromDecimal_ChoosesTheWidthByDigitsAndScale(string text, VariantPrimitiveType expected)
        {
            decimal value = D(text);

            VariantValue fromDecimal = VariantValue.FromDecimal(value);
            Assert.Equal(expected, fromDecimal.PrimitiveType);
            AssertRoundTrips(value, fromDecimal);

            VariantValue fromSqlDecimal = VariantValue.FromSqlDecimal(new SqlDecimal(value));
            Assert.Equal(expected, fromSqlDecimal.PrimitiveType);
            AssertRoundTrips(value, fromSqlDecimal);
        }

        [Fact]
        public void FromDecimal_TenthDecimalPlace_EncodesAsDecimal8()
        {
            (_, byte[] encoded) = s_builder.Encode(VariantValue.FromDecimal(0.0000000001m));

            // Decimal8 header, scale 10, unscaled 1.
            Assert.Equal(new byte[] { 0x24, 0x0A, 0x01, 0, 0, 0, 0, 0, 0, 0 }, encoded);
        }

        [Fact]
        public void FromSqlDecimal_UsesTheValueNotTheDeclaredPrecision()
        {
            // Declared precision 38, but the value is 123.45.
            SqlDecimal value = new SqlDecimal(38, 2, true, 12345, 0, 0, 0);

            VariantValue variant = VariantValue.FromSqlDecimal(value);

            Assert.Equal(VariantPrimitiveType.Decimal4, variant.PrimitiveType);
            AssertSameDecimal(123.45m, variant.AsDecimal());
        }

        [Fact]
        public void FromSqlDecimal_BeyondSystemDecimal_IsDecimal16()
        {
            SqlDecimal value = SqlDecimal.Parse("12345678901234567890123456789012345678");

            VariantValue variant = VariantValue.FromSqlDecimal(value);

            Assert.Equal(VariantPrimitiveType.Decimal16, variant.PrimitiveType);
            (byte[] metadata, byte[] encoded) = s_builder.Encode(variant);
            Assert.Equal(value, new VariantReader(metadata, encoded).GetSqlDecimal());
        }

        // ---------------------------------------------------------------
        // Reading values another writer encoded out of range
        // ---------------------------------------------------------------

        [Theory]
        [InlineData(new byte[] { 0x20, 0x1C, 0x0C, 0xD8, 0x70, 0x6C })]                         // the issue's first row: scale 28
        [InlineData(new byte[] { 0x20, 0x0A, 0x01, 0x00, 0x00, 0x00 })]                         // the issue's fourth row: scale 10
        [InlineData(new byte[] { 0x20, 0x00, 0x00, 0xCA, 0x9A, 0x3B })]                         // 1,000,000,000: 10 digits
        [InlineData(new byte[] { 0x20, 0x00, 0x00, 0x00, 0x00, 0x80 })]                         // int.MinValue
        public void Decimal4_OutOfRange_IsRejectedWhenRead(byte[] encoded)
        {
            Assert.Throws<InvalidDataException>(() => Read(encoded).GetDecimal4());
            Assert.Throws<InvalidDataException>(() => Read(encoded).GetSqlDecimal());
            Assert.Throws<InvalidDataException>(() => Read(encoded).ToVariantValue());
        }

        [Theory]
        [InlineData(new byte[] { 0x24, 0x13, 0xD2, 0x0A, 0x1F, 0xEB, 0x8C, 0xA9, 0x54, 0xAB })] // the issue's third row: scale 19
        [InlineData(new byte[] { 0x24, 0x00, 0x00, 0x00, 0x64, 0xA7, 0xB3, 0xB6, 0xE0, 0x0D })] // 10^18: 19 digits
        [InlineData(new byte[] { 0x24, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80 })] // long.MinValue
        public void Decimal8_OutOfRange_IsRejectedWhenRead(byte[] encoded)
        {
            Assert.Throws<InvalidDataException>(() => Read(encoded).GetDecimal8());
            Assert.Throws<InvalidDataException>(() => Read(encoded).GetSqlDecimal());
            Assert.Throws<InvalidDataException>(() => Read(encoded).ToVariantValue());
        }

        [Fact]
        public void Decimal16_ScaleAbove38_IsRejectedWhenRead()
        {
            byte[] encoded = new byte[18];
            encoded[0] = 0x28;
            encoded[1] = 39;
            encoded[2] = 1;
            Assert.Throws<InvalidDataException>(() => Read(encoded).GetDecimal16Raw(out _));
            Assert.Throws<InvalidDataException>(() => Read(encoded).GetSqlDecimal());
            Assert.Throws<InvalidDataException>(() => Read(encoded).ToVariantValue());
        }

        [Fact]
        public void Decimal_AtTheLimits_IsAcceptedWhenRead()
        {
            // 0.999999999 as a Decimal4 and -999999999999999999 as a Decimal8.
            AssertSameDecimal(0.999999999m, Read(new byte[] { 0x20, 0x09, 0xFF, 0xC9, 0x9A, 0x3B }).GetDecimal4());
            AssertSameDecimal(-999999999999999999m,
                Read(new byte[] { 0x24, 0x00, 0x01, 0x00, 0x9C, 0x58, 0x4C, 0x49, 0x1F, 0xF2 }).GetDecimal8());
        }

        // ---------------------------------------------------------------
        // Helpers
        // ---------------------------------------------------------------

        private static byte[] Write(Action<VariantValueWriter> write)
        {
            VariantMetadataBuilder metadata = new VariantMetadataBuilder();
            metadata.Build(out int[] idRemap);
            using VariantValueWriter writer = new VariantValueWriter(metadata, idRemap);
            write(writer);
            return writer.ToArray();
        }

        private static VariantReader Read(byte[] encoded) => new VariantReader(s_metadata, encoded);

        private static void AssertRoundTrips(decimal expected, VariantValue variant)
        {
            (byte[] metadata, byte[] encoded) = s_builder.Encode(variant);
            SqlDecimal actual = new VariantReader(metadata, encoded).GetSqlDecimal();
            Assert.Equal(expected.ToString(CultureInfo.InvariantCulture), actual.ToString());
        }

        /// <summary>Checks the value and the scale, which decimal equality ignores.</summary>
        private static void AssertSameDecimal(decimal expected, decimal actual) =>
            Assert.Equal(expected.ToString(CultureInfo.InvariantCulture), actual.ToString(CultureInfo.InvariantCulture));
    }
}
