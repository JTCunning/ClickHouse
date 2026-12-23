#include <Server/OTAP/OTAPCbor.h>

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <fmt/format.h>

#include <bit>
#include <cmath>
#include <cstdint>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{
    constexpr size_t MAX_CBOR_DEPTH = 32;

    class CborReader
    {
    public:
        explicit CborReader(std::string_view data_) : data(data_) {}

        void decodeValue(WriteBuffer & out, size_t depth)
        {
            if (depth > MAX_CBOR_DEPTH)
                throw Exception(ErrorCodes::INCORRECT_DATA, "CBOR attribute nesting depth exceeds limit {}", MAX_CBOR_DEPTH);

            const UInt8 initial = readU8();
            const UInt8 major = initial >> 5;
            const UInt8 ai = initial & 0x1FU;

            switch (major)
            {
                case 0:
                {
                    writeIntText(readArg(ai), out);
                    return;
                }
                case 1:
                {
                    const UInt64 v = readArg(ai);
                    if (v <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                        writeIntText(-1 - static_cast<Int64>(v), out);
                    else
                        writeString(fmt::format("-{}", v), out);
                    return;
                }
                case 2:
                {
                    String raw = readBytesOrString(ai, major);
                    writeJSONString(base64Encode(raw), out, format_settings);
                    return;
                }
                case 3:
                {
                    String text = readBytesOrString(ai, major);
                    writeJSONString(text, out, format_settings);
                    return;
                }
                case 4:
                {
                    writeChar('[', out);
                    if (ai == 31)
                    {
                        bool first = true;
                        while (peekU8() != 0xFF)
                        {
                            if (!first)
                                writeChar(',', out);
                            first = false;
                            decodeValue(out, depth + 1);
                        }
                        readU8();
                    }
                    else
                    {
                        const UInt64 count = readArg(ai);
                        for (UInt64 i = 0; i < count; ++i)
                        {
                            if (i > 0)
                                writeChar(',', out);
                            decodeValue(out, depth + 1);
                        }
                    }
                    writeChar(']', out);
                    return;
                }
                case 5:
                {
                    writeChar('{', out);
                    auto decode_key = [&]()
                    {
                        String key_json;
                        {
                            WriteBufferFromString kbuf(key_json);
                            decodeValue(kbuf, depth + 1);
                            kbuf.finalize();
                        }
                        if (!key_json.empty() && key_json.front() == '"')
                            writeString(key_json, out);
                        else
                            writeJSONString(key_json, out, format_settings);
                    };
                    if (ai == 31)
                    {
                        bool first = true;
                        while (peekU8() != 0xFF)
                        {
                            if (!first)
                                writeChar(',', out);
                            first = false;
                            decode_key();
                            writeChar(':', out);
                            decodeValue(out, depth + 1);
                        }
                        readU8();
                    }
                    else
                    {
                        const UInt64 count = readArg(ai);
                        for (UInt64 i = 0; i < count; ++i)
                        {
                            if (i > 0)
                                writeChar(',', out);
                            decode_key();
                            writeChar(':', out);
                            decodeValue(out, depth + 1);
                        }
                    }
                    writeChar('}', out);
                    return;
                }
                case 6:
                {
                    (void)readArg(ai);
                    decodeValue(out, depth + 1);
                    return;
                }
                case 7:
                {
                    if (ai == 20)
                        writeString("false", out);
                    else if (ai == 21)
                        writeString("true", out);
                    else if (ai == 22 || ai == 23)
                        writeString("null", out);
                    else if (ai == 25)
                        writeFloat(decodeHalf(readBE<UInt16>()), out);
                    else if (ai == 26)
                        writeFloat(static_cast<Float64>(std::bit_cast<Float32>(readBE<UInt32>())), out);
                    else if (ai == 27)
                        writeFloat(std::bit_cast<Float64>(readBE<UInt64>()), out);
                    else if (ai < 20)
                        writeIntText(ai, out);
                    else if (ai == 24)
                        writeIntText(readU8(), out);
                    else
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Unsupported CBOR simple value {}", static_cast<unsigned>(ai));
                    return;
                }
                default:
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid CBOR major type");
            }
        }

    private:
        [[nodiscard]] UInt8 peekU8() const
        {
            if (pos >= data.size())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of CBOR payload");
            return static_cast<UInt8>(data[pos]);
        }

        UInt8 readU8()
        {
            const UInt8 b = peekU8();
            ++pos;
            return b;
        }

        template <typename T>
        T readBE()
        {
            if (pos + sizeof(T) > data.size())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of CBOR payload");
            T v = 0;
            for (size_t i = 0; i < sizeof(T); ++i)
                v = static_cast<T>((v << 8) | static_cast<UInt8>(data[pos + i]));
            pos += sizeof(T);
            return v;
        }

        UInt64 readArg(UInt8 ai)
        {
            if (ai < 24)
                return ai;
            if (ai == 24)
                return readU8();
            if (ai == 25)
                return readBE<UInt16>();
            if (ai == 26)
                return readBE<UInt32>();
            if (ai == 27)
                return readBE<UInt64>();
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid CBOR additional info {}", static_cast<unsigned>(ai));
        }

        String readBytesOrString(UInt8 ai, UInt8 major)
        {
            if (ai == 31)
            {
                String combined;
                while (peekU8() != 0xFF)
                {
                    const UInt8 chunk_hdr = readU8();
                    if ((chunk_hdr >> 5) != major || (chunk_hdr & 0x1FU) == 31)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid indefinite-length CBOR chunk");
                    const UInt64 len = readArg(chunk_hdr & 0x1FU);
                    if (len > data.size() - pos)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "CBOR chunk length exceeds payload");
                    combined.append(data.data() + pos, static_cast<size_t>(len));
                    pos += static_cast<size_t>(len);
                }
                readU8();
                return combined;
            }
            const UInt64 len = readArg(ai);
            if (len > data.size() - pos)
                throw Exception(ErrorCodes::INCORRECT_DATA, "CBOR string/bytes length exceeds payload");
            String res(data.data() + pos, static_cast<size_t>(len));
            pos += static_cast<size_t>(len);
            return res;
        }

        static Float64 decodeHalf(UInt16 h)
        {
            const int sign = (h >> 15) & 1;
            const int exp = (h >> 10) & 0x1F;
            const int mant = h & 0x3FF;
            Float64 val = 0.0;
            if (exp == 0)
                val = std::ldexp(static_cast<Float64>(mant), -24);
            else if (exp == 31)
                val = mant == 0 ? std::numeric_limits<Float64>::infinity() : std::numeric_limits<Float64>::quiet_NaN();
            else
                val = std::ldexp(static_cast<Float64>(mant + 1024), exp - 25);
            return sign ? -val : val;
        }

        static void writeFloat(Float64 val, WriteBuffer & out)
        {
            if (std::isfinite(val))
                writeString(fmt::format("{}", val), out);
            else
                writeString("null", out);
        }

        std::string_view data;
        size_t pos = 0;
        FormatSettings format_settings;
    };
}

String decodeOTAPCborToJSON(std::string_view cbor)
{
    if (cbor.empty())
        return {};
    String result;
    WriteBufferFromString out(result);
    CborReader reader(cbor);
    reader.decodeValue(out, 0);
    out.finalize();
    return result;
}

}
