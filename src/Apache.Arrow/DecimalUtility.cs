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
#if NET7_0_OR_GREATER
using System.Buffers.Binary;
#endif
using System.Data.SqlTypes;
using System.Numerics;

namespace Apache.Arrow
{
    /// <summary>
    /// This is semi-optimised best attempt at converting to / from decimal and the buffers
    /// </summary>
    internal static class DecimalUtility
    {
        private static readonly BigInteger _maxDecimal = new BigInteger(decimal.MaxValue);
        private static readonly BigInteger _minDecimal = new BigInteger(decimal.MinValue);
        private static readonly ulong[] s_powersOfTen =
        {
            1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000, 10000000000, 100000000000,
            1000000000000, 10000000000000, 100000000000000, 1000000000000000, 10000000000000000, 100000000000000000,
            1000000000000000000, 10000000000000000000
        };

        private static int PowersOfTenLength => s_powersOfTen.Length - 1;

#if NET7_0_OR_GREATER
        // decimal mantissa is 96 bits unsigned
        private static readonly UInt128 s_maxDecimalMantissa = new UInt128(0x0000_0000_FFFF_FFFF, 0xFFFF_FFFF_FFFF_FFFF);

        private static readonly UInt128[] s_uint128PowersOfTen = ComputeUInt128Powers();

        private static UInt128[] ComputeUInt128Powers()
        {
            var powers = new UInt128[39]; // 10^0 through 10^38
            powers[0] = 1;
            for (int i = 1; i < powers.Length; i++)
                powers[i] = powers[i - 1] * 10;
            return powers;
        }
#endif

        internal static decimal GetDecimal(in ArrowBuffer valueBuffer, int index, int scale, int byteWidth)
        {
            if (!TryGetDecimal(valueBuffer, index, scale, byteWidth, out decimal result))
            {
                throw new OverflowException("Value is too large or too small to be represented as a decimal");
            }
            return result;
        }

        internal static bool TryGetDecimal(in ArrowBuffer valueBuffer, int index, int scale, int byteWidth, out decimal result)
        {
            int startIndex = index * byteWidth;
            ReadOnlySpan<byte> value = valueBuffer.Span.Slice(startIndex, byteWidth);

#if NET7_0_OR_GREATER
            if (byteWidth == 16)
            {
                Int128 int128Value = BinaryPrimitives.ReadInt128LittleEndian(value);
                return TryGetDecimalViaInt128(int128Value, scale, out result);
            }

            if (byteWidth == 32)
            {
                // Check if the value fits in 128 bits (upper 128 bits are sign extension)
                Int128 lower = BinaryPrimitives.ReadInt128LittleEndian(value);
                Int128 upper = BinaryPrimitives.ReadInt128LittleEndian(value.Slice(16));
                Int128 signExtension = lower < 0 ? Int128.NegativeOne : Int128.Zero;
                if (upper == signExtension)
                {
                    return TryGetDecimalViaInt128(lower, scale, out result);
                }
            }
#endif

            return TryGetDecimalViaBigInteger(value, scale, out result);
        }

#if NET7_0_OR_GREATER
        private static bool TryGetDecimalViaInt128(Int128 integerValue, int scale, out decimal result)
        {
            bool negative = integerValue < 0;
            UInt128 abs = negative ? (UInt128)(-integerValue) : (UInt128)integerValue;

            // Fast path: value fits directly in decimal (96-bit mantissa, scale <= 28)
            if (abs <= s_maxDecimalMantissa && scale <= 28)
            {
                result = UInt128ToDecimal(abs, negative, (byte)scale);
                return true;
            }

            if (scale == 0)
            {
                result = default;
                return false;
            }

            // Split into integer and fractional parts
            if (scale <= 38)
            {
                UInt128 scaleBy = s_uint128PowersOfTen[scale];
                (UInt128 intPart, UInt128 fracPart) = UInt128.DivRem(abs, scaleBy);

                if (intPart > s_maxDecimalMantissa)
                {
                    result = default;
                    return false;
                }

                decimal intDecimal = UInt128ToDecimal(intPart, negative, 0);

                // Reduce fractional part to fit decimal constraints
                int fracScale = scale;
                while (fracPart > s_maxDecimalMantissa || fracScale > 28)
                {
                    fracPart /= 10;
                    fracScale--;
                }

                decimal fracDecimal = UInt128ToDecimal(fracPart, false, (byte)fracScale);
                result = negative ? intDecimal - fracDecimal : intDecimal + fracDecimal;
                return true;
            }
            else
            {
                // scale > 38: abs < 2^127 < 10^39, so the integer part is 0 or very small.
                // Reduce mantissa and scale together until they fit decimal constraints.
                UInt128 mantissa = abs;
                int decScale = scale;
                while (mantissa > s_maxDecimalMantissa || decScale > 28)
                {
                    mantissa /= 10;
                    decScale--;
                }

                result = UInt128ToDecimal(mantissa, negative, (byte)decScale);
                return true;
            }
        }

        private static decimal UInt128ToDecimal(UInt128 value, bool negative, byte scale)
        {
            ulong lo64 = (ulong)(value & ulong.MaxValue);
            uint hi32 = (uint)(value >> 64);
            return new decimal((int)lo64, (int)(lo64 >> 32), (int)hi32, negative, scale);
        }
#endif

        private static bool TryGetDecimalViaBigInteger(ReadOnlySpan<byte> value, int scale, out decimal result)
        {
            BigInteger integerValue;

#if NETCOREAPP
            integerValue = new BigInteger(value);
#else
            integerValue = new BigInteger(value.ToArray());
#endif

            if (integerValue > _maxDecimal || integerValue < _minDecimal)
            {
                BigInteger scaleBy = BigInteger.Pow(10, scale);
                BigInteger integerPart = BigInteger.DivRem(integerValue, scaleBy, out BigInteger fractionalPart);

                if (integerPart > _maxDecimal || integerPart < _minDecimal)
                {
                    result = default;
                    return false;
                }

                result = (decimal)integerPart + FractionToDecimal(fractionalPart, scale);
                return true;
            }
            else
            {
                result = DivideByScale(integerValue, scale);
                return true;
            }
        }

        // The most chars formatting or parsing a decimal puts on the stack
        private const int StackAllocThreshold = 256;

        /// <summary>
        /// The most decimal digits a value of <paramref name="byteWidth"/> bytes can have: a byte
        /// holds fewer than 2.5 digits.
        /// </summary>
        private static int MaxDigits(int byteWidth) => byteWidth * 5 / 2 + 1;

        /// <summary>
        /// The zeros to append to the digits of <paramref name="value"/> to give it
        /// <paramref name="scale"/> digits after the point. The scale comes from the type, which
        /// can come from untrusted data, so this doesn't pad further than any value can use: a
        /// nonzero value padded more than the width holds overflows, and padding zero changes
        /// nothing.
        /// </summary>
        private static int ParsePadding(string value, int scale, int neededScale, int byteWidth)
        {
            int padding = scale - neededScale;
            if (padding <= MaxDigits(byteWidth))
            {
                return padding;
            }

            foreach (char c in value)
            {
                if (c > '0' && c <= '9')
                {
                    throw new OverflowException($"Decimal size greater than {byteWidth} bytes: {value} with scale {scale}");
                }
                if (c != '0' && c != '.' && c != '-' && c != '+')
                {
                    throw new ArgumentException($"Unable to parse {value} as decimal");
                }
            }
            return 0;
        }

#if NETCOREAPP
        internal unsafe static string GetString(in ArrowBuffer valueBuffer, int index, int precision, int scale, int byteWidth)
        {
            int startIndex = index * byteWidth;
            ReadOnlySpan<byte> value = valueBuffer.Span.Slice(startIndex, byteWidth);
            BigInteger integerValue = new BigInteger(value);
            if (scale == 0)
            {
                return integerValue.ToString();
            }

            bool negative = integerValue.Sign < 0;
            if (negative)
            {
                integerValue = -integerValue;
            }

            // The precision and scale come from the type, which can come from untrusted data, so
            // size the buffer by the digits the value can have, and keep large buffers off the stack.
            int start = scale + 3;
            long bufferLength = (long)start + Math.Min(precision, MaxDigits(byteWidth));
            if (bufferLength < 0 || bufferLength > int.MaxValue)
            {
                throw new OverflowException($"Value: {integerValue} cannot be formatted with scale {scale}");
            }
            Span<char> result = bufferLength <= StackAllocThreshold
                ? stackalloc char[StackAllocThreshold].Slice(0, (int)bufferLength)
                : new char[bufferLength];
            if (!integerValue.TryFormat(result.Slice(start), out int charsWritten) || charsWritten > precision)
            {
                throw new OverflowException($"Value: {integerValue} cannot be formatted");
            }

            if (scale >= charsWritten)
            {
                int length = charsWritten;
                result[++length] = '0';
                result[++length] = '.';
                while (scale > length - 2)
                {
                    result[++length] = '0';
                }
                start = charsWritten + 1;
                charsWritten = length;
            }
            else
            {
                result.Slice(start, charsWritten - scale).CopyTo(result.Slice(--start));
                charsWritten++;
                result[charsWritten + 1] = '.';
            }

            if (negative)
            {
                result[--start] = '-';
                charsWritten++;
            }

            return new string(result.Slice(start, charsWritten));
        }
#else
        internal unsafe static string GetString(in ArrowBuffer valueBuffer, int index, int precision, int scale, int byteWidth)
        {
            int startIndex = index * byteWidth;
            ReadOnlySpan<byte> value = valueBuffer.Span.Slice(startIndex, byteWidth);
            BigInteger integerValue = new BigInteger(value.ToArray());
            if (scale == 0)
            {
                return integerValue.ToString();
            }

            bool negative = integerValue.Sign < 0;
            if (negative)
            {
                integerValue = -integerValue;
            }

            string toString = integerValue.ToString();
            int charsWritten = toString.Length;
            if (charsWritten > precision)
            {
                throw new OverflowException($"Value: {integerValue} cannot be formatted");
            }

            // The precision comes from the type, which can come from untrusted data, so size the
            // buffer by the value instead.
            long bufferLength = (long)Math.Max(charsWritten, scale) + 3;
            if (bufferLength > int.MaxValue)
            {
                throw new OverflowException($"Value: {integerValue} cannot be formatted with scale {scale}");
            }
            char[] result = new char[bufferLength];
            int pos = 0;
            if (negative)
            {
                result[pos++] = '-';
            }
            if (scale >= charsWritten)
            {
                result[pos++] = '0';
                result[pos++] = '.';
                int length = 0;
                while (scale > charsWritten + length)
                {
                    result[pos++] = '0';
                    length++;
                }
                toString.CopyTo(0, result, pos, charsWritten);
                pos += charsWritten;
            }
            else
            {
                int wholePartLength = charsWritten - scale;
                toString.CopyTo(0, result, pos, wholePartLength);
                pos += wholePartLength;
                result[pos++] = '.';
                toString.CopyTo(wholePartLength, result, pos, scale);
                pos += scale;
            }
            return new string(result, 0, pos);
        }
#endif

        internal static SqlDecimal GetSqlDecimal128(in ArrowBuffer valueBuffer, int index, int precision, int scale)
        {
            const int byteWidth = 16;
            const int intWidth = byteWidth / 4;
            const int longWidth = byteWidth / 8;

            byte mostSignificantByte = valueBuffer.Span[(index + 1) * byteWidth - 1];
            bool isPositive = (mostSignificantByte & 0x80) == 0;

            if (isPositive)
            {
                ReadOnlySpan<int> value = valueBuffer.Span.CastTo<int>().Slice(index * intWidth, intWidth);
                return new SqlDecimal((byte)precision, (byte)scale, true, value[0], value[1], value[2], value[3]);
            }
            else
            {
                ReadOnlySpan<long> value = valueBuffer.Span.CastTo<long>().Slice(index * longWidth, longWidth);
                long data1 = -value[0];
                long data2 = (data1 == 0) ? -value[1] : ~value[1];

                return new SqlDecimal((byte)precision, (byte)scale, false, (int)(data1 & 0xffffffff), (int)(data1 >> 32), (int)(data2 & 0xffffffff), (int)(data2 >> 32));
            }
        }

        private static decimal FractionToDecimal(BigInteger fractionalPart, int scale)
        {
            // The fractional BigInteger may have more digits than decimal can represent (~28-29).
            // Reduce it by dividing out powers of 10, losing the least-significant digits,
            // then divide the remainder by the reduced scale.
            int digitsRemoved = 0;
            while (fractionalPart > _maxDecimal || fractionalPart < _minDecimal)
            {
                fractionalPart /= 10;
                digitsRemoved++;
            }

            return DivideByScale(fractionalPart, scale - digitsRemoved);
        }

        private static decimal DivideByScale(BigInteger integerValue, int scale)
        {
            decimal result = (decimal)integerValue; // this cast is safe here
            int drop = scale;
            while (drop > PowersOfTenLength)
            {
                result /= s_powersOfTen[PowersOfTenLength];
                drop -= PowersOfTenLength;
            }

            result /= s_powersOfTen[drop];
            return result;
        }

        private static class EncodingPowersOfTen
        {
            internal static readonly BigInteger[] Values =
                ComputeEncodingPowersOfTen();
        }

        private static BigInteger[] ComputeEncodingPowersOfTen()
        {
            var powers = new BigInteger[77];
            powers[0] = BigInteger.One;

            for (int i = 1; i < powers.Length; i++)
            {
                powers[i] = powers[i - 1] * 10;
            }

            return powers;
        }

        private static BigInteger GetEncodingPowerOfTen(int exponent)
        {
            BigInteger[] powers = EncodingPowersOfTen.Values;
            return (uint)exponent < (uint)powers.Length
                ? powers[exponent]
                : BigInteger.Pow(10, exponent);
        }

#if NET7_0_OR_GREATER
        private static class Decimal128EncodingLimits
        {
            internal static readonly UInt128[] MaxMantissas =
                ComputeMaxMantissas();

            private static UInt128[] ComputeMaxMantissas()
            {
                var limits = new UInt128[39];

                for (int i = 0; i < limits.Length; i++)
                {
                    limits[i] =
                        (UInt128)Int128.MaxValue /
                        s_uint128PowersOfTen[i];
                }

                return limits;
            }
        }

        private static bool TryEncodeDecimal128(
            decimal value,
            int precision,
            int scale,
            Span<byte> bytes)
        {
            if (!BitConverter.IsLittleEndian ||
                bytes.Length != 16 ||
                precision < 1 ||
                precision > 38 ||
                scale < 0 ||
                scale > 38)
            {
                return false;
            }

            Span<int> bits = stackalloc int[4];
            decimal.GetBits(value, bits);

            int sourceScale = (bits[3] >> 16) & 0xFF;

            if (sourceScale > scale)
            {
                return false;
            }

            UInt128 mantissa =
                ((UInt128)unchecked((uint)bits[2]) << 64) |
                ((UInt128)unchecked((uint)bits[1]) << 32) |
                unchecked((uint)bits[0]);

            if (mantissa >= s_uint128PowersOfTen[precision])
            {
                return false;
            }

            int delta = scale - sourceScale;

            if (delta != 0)
            {
                if (mantissa >
                    Decimal128EncodingLimits.MaxMantissas[delta])
                {
                    return false;
                }

                mantissa *= s_uint128PowersOfTen[delta];
            }

            Int128 encoded = (Int128)mantissa;

            if ((bits[3] & int.MinValue) != 0)
            {
                encoded = -encoded;
            }

            BinaryPrimitives.WriteInt128LittleEndian(
                bytes, encoded);

            return true;
        }
#endif

        internal static void GetBytes(decimal value, int precision, int scale, int byteWidth, Span<byte> bytes)
        {
#if NET7_0_OR_GREATER
            if (byteWidth == 16 &&
                TryEncodeDecimal128(value, precision, scale, bytes))
            {
                return;
            }
#endif

            // create BigInteger from decimal
            BigInteger bigInt;

#if NET5_0_OR_GREATER
            Span<int> decimalBits = stackalloc int[4];
            decimal.GetBits(value, decimalBits);
#else
            int[] decimalBits = decimal.GetBits(value);
#endif

            int decScale = (decimalBits[3] >> 16) & 0x7F;
#if NETCOREAPP
            Span<byte> bigIntBytes = stackalloc byte[13];

            Span<byte> intBytes = stackalloc byte[4];
            for (int i = 0; i < 3; i++)
            {
                int bit = decimalBits[i];
                if (!BitConverter.TryWriteBytes(intBytes, bit))
                    throw new OverflowException($"Could not extract bytes from int {bit}");

                for (int j = 0; j < 4; j++)
                {
                    bigIntBytes[4 * i + j] = intBytes[j];
                }
            }
            bigInt = new BigInteger(bigIntBytes);
#else
            byte[] bigIntBytes = new byte[13];
            for (int i = 0; i < 3; i++)
            {
                int bit = decimalBits[i];
                byte[] intBytes = BitConverter.GetBytes(bit);
                for (int j = 0; j < intBytes.Length; j++)
                {
                    bigIntBytes[4 * i + j] = intBytes[j];
                }
            }
            bigInt = new BigInteger(bigIntBytes);
#endif

            if (value < 0)
            {
                bigInt = -bigInt;
            }

            // validate precision and scale
            if (decScale > scale)
                throw new OverflowException($"Decimal scale cannot be greater than that in the Arrow vector: {decScale} != {scale}");

            if (bigInt >= GetEncodingPowerOfTen(precision))
                throw new OverflowException($"Decimal precision cannot be greater than that in the Arrow vector: {value} has precision > {precision}");

            if (decScale < scale) // pad with trailing zeros
            {
                bigInt *= GetEncodingPowerOfTen(scale - decScale);
            }

            // extract bytes from BigInteger
            if (bytes.Length != byteWidth)
            {
                throw new OverflowException($"ValueBuffer size not equal to {byteWidth} byte width: {bytes.Length}");
            }

            int bytesWritten;
#if NETCOREAPP
            if (!bigInt.TryWriteBytes(bytes, out bytesWritten, false, !BitConverter.IsLittleEndian))
                throw new OverflowException("Could not extract bytes from integer value " + bigInt);
#else
            byte[] tempBytes = bigInt.ToByteArray();
            if (tempBytes.Length > bytes.Length)
                throw new OverflowException("Could not extract bytes from integer value " + bigInt);
            tempBytes.CopyTo(bytes);
            bytesWritten = tempBytes.Length;
#endif

            if (bytes.Length > byteWidth)
            {
                throw new OverflowException($"Decimal size greater than {byteWidth} bytes: {bytes.Length}");
            }

            if (bigInt.Sign == -1)
            {
                for (int i = bytesWritten; i < byteWidth; i++)
                {
                    bytes[i] = 255;
                }
            }
        }

        internal static void GetBytes(string value, int precision, int scale, int byteWidth, Span<byte> bytes)
        {
            if (value == null || value.Length == 0)
            {
                throw new ArgumentException("numeric value may not be null or blank", nameof(value));
            }

            int start = 0;
            if (value[0] == '-' || value[0] == '+')
            {
                start++;
            }
            while (value[start] == '0' && start < value.Length - 1)
            {
                start++;
            }

            int pos = value.IndexOf('.');
            int neededPrecision = value.Length - start;
            int neededScale;
            if (pos == -1)
            {
                neededScale = 0;
            }
            else
            {
                neededPrecision--;
                neededScale = value.Length - pos - 1;
            }

            if (neededScale > scale)
            {
                throw new OverflowException($"Decimal scale cannot be greater than that in the Arrow vector: {value} has scale > {scale}");
            }
            if (neededPrecision > precision)
            {
                throw new OverflowException($"Decimal precision cannot be greater than that in the Arrow vector: {value} has precision > {precision}");
            }

#if NETCOREAPP
            ReadOnlySpan<char> src = value.AsSpan();
            int padding = ParsePadding(value, scale, neededScale, byteWidth);
            int bufferLength = value.Length + padding;
            Span<char> buffer = bufferLength <= StackAllocThreshold
                ? stackalloc char[StackAllocThreshold]
                : new char[bufferLength];

            int end;
            if (pos == -1)
            {
                src.CopyTo(buffer);
                end = src.Length;
            }
            else
            {
                src.Slice(0, pos).CopyTo(buffer);
                src.Slice(pos + 1).CopyTo(buffer.Slice(pos));
                end = src.Length - 1;
            }

            for (int i = 0; i < padding; i++)
            {
                buffer[end++] = '0';
            }

            if (!BigInteger.TryParse(buffer.Slice(0, end), out BigInteger bigInt))
            {
                throw new ArgumentException($"Unable to parse {value} as decimal");
            }

            if (!bigInt.TryWriteBytes(bytes, out int bytesWritten, false, !BitConverter.IsLittleEndian))
            {
                throw new OverflowException("Could not extract bytes from integer value " + bigInt);
            }
#else
            int padding = ParsePadding(value, scale, neededScale, byteWidth);
            char[] buffer = new char[value.Length + padding];

            int end;
            if (pos == -1)
            {
                value.CopyTo(0, buffer, 0, value.Length);
                end = value.Length;
            }
            else
            {
                value.CopyTo(0, buffer, 0, pos);
                value.CopyTo(pos + 1, buffer, pos, neededScale);
                end = value.Length - 1;
            }

            for (int i = 0; i < padding; i++)
            {
                buffer[end++] = '0';
            }

            if (!BigInteger.TryParse(new string(buffer, 0, end), out BigInteger bigInt))
            {
                throw new ArgumentException($"Unable to parse {value} as decimal");
            }

            byte[] tempBytes = bigInt.ToByteArray();
            try
            {
                tempBytes.CopyTo(bytes);
            }
            catch (ArgumentException)
            {
                throw new OverflowException("Could not extract bytes from integer value " + bigInt);
            }
            int bytesWritten = tempBytes.Length;
#endif

            if (bytes.Length > byteWidth)
            {
                throw new OverflowException($"Decimal size greater than {byteWidth} bytes: {bytes.Length}");
            }

            byte fill = bigInt.Sign == -1 ? (byte)255 : (byte)0;
            for (int i = bytesWritten; i < byteWidth; i++)
            {
                bytes[i] = fill;
            }
        }

        internal static void GetBytes(SqlDecimal value, int precision, int scale, Span<byte> bytes)
        {
            if (value.Precision != precision || value.Scale != scale)
            {
                value = SqlDecimal.ConvertToPrecScale(value, precision, scale);
            }

#if NET7_0_OR_GREATER
            value.WriteTdsValue(bytes.CastTo<uint>());
#else
            value.Data.AsSpan().CopyTo(bytes.CastTo<int>());
#endif

            if (!value.IsPositive)
            {
                Span<long> longSpan = bytes.CastTo<long>();
                longSpan[0] = -longSpan[0];
                longSpan[1] = (longSpan[0] == 0) ? -longSpan[1] : ~longSpan[1];
            }
        }
    }
}
