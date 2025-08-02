#include "help_func.hpp"
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <netinet/in.h>
#include <unistd.h>
void debug_func_hex(const char *response_buffer, int num){
    std::cout << "DEBUG send_api_versions_response hexdump (your program's buffer before send):\n";
    std::cout << "Idx  | Hex                                               | ASCII\n";
    std::cout << "-----+---------------------------------------------------+-----------------\n";
    for (int i = 0; i < num; ++i) {
        if (i % 16 == 0) { // Start a new line every 16 bytes, and print index
            printf("%04X | ", i);
        }
        printf("%02X ", static_cast<unsigned char>(response_buffer[i]));
        if ((i + 1) % 16 == 0 || i == num - 1) { // End of line or end of buffer
            // Add padding for ASCII part if line is not full
            if ((i + 1) % 16 != 0) {
                for (int j = 0; j < (16 - (i + 1) % 16); ++j) {
                    printf("   "); // 3 spaces for each missing byte
                }
            }
            // Print ASCII representation
            printf(" | ");
            int start_ascii = (i / 16) * 16;
            for (int k = start_ascii; k <= i; ++k) {
                char c = response_buffer[k];
                if (c >= 32 && c <= 126) { // Printable ASCII range
                    printf("%c", c);
                } else {
                    printf("."); // Non-printable characters as dots
                }
            }
            std::cout << std::endl;
        }
    }
    std::cout << std::endl;
}
size_t encode_varint(int32_t value, char* buffer) {
    uint32_t u_value = (uint32_t)value;
    size_t count = 0;
    do {
        uint8_t byte = u_value & 0x7F;
        u_value >>= 7;

        if (u_value != 0) {
            byte |= 0x80; // Set MSB if there are more bytes to follow
        }
        buffer[count++] = static_cast<char>(byte);
    } while (u_value != 0);
    return count;
}
void print_bytes_debug(const char* label, const char* buffer, size_t count) {
    std::cerr << "DEBUG Bytes - " << label << ": ";
    for (size_t i = 0; i < count; ++i) {
        std::cerr << std::hex << std::setw(2) << std::setfill('0') << (static_cast<unsigned char>(buffer[i])) << " ";
    }
    std::cerr << std::dec << std::endl; // Reset to decimal for other prints
}
std::map<std::string, std::unique_ptr<TopicInfo>> fetch_all_requested_topic_info(
    const std::vector<std::string>& requested_topic_names,
    const std::vector<RecordBatch>& data) {

    std::map<std::string, std::unique_ptr<TopicInfo>> topic_info_map;

    // First pass: Collect all topic IDs and their names from the logs
    // This makes subsequent partition lookups faster
    std::map<KafkaUuid, std::string> topic_id_to_name_map;
    for (const auto& batch : data) {
        for (const auto& record : batch.records) {
            if (record.header.type == 2 && std::holds_alternative<TopicRecordPayload>(record.payload)) {
                const auto& topic_payload = std::get<TopicRecordPayload>(record.payload);
                topic_id_to_name_map[topic_payload.topic_id] = topic_payload.name;

                // If this topic is one of the requested ones, initialize its entry in our map
                bool is_requested = false;
                for(const auto& req_name : requested_topic_names) {
                    if (topic_payload.name == req_name) {
                        is_requested = true;
                        break;
                    }
                }

                if (is_requested) {
                    auto found_topic_info = std::make_unique<TopicInfo>();
                    found_topic_info->name = topic_payload.name;
                    found_topic_info->id = topic_payload.topic_id;
                    topic_info_map[topic_payload.name] = std::move(found_topic_info);
                }
            }
        }
    }

    for (const auto& batch : data) {
        for (const auto& record : batch.records) {
            if (record.header.type == 3 && std::holds_alternative<PartitionRecordPayload>(record.payload)) {
                const auto& partition_payload = std::get<PartitionRecordPayload>(record.payload);

                // Check if this partition belongs to a topic we found and need
                if (topic_id_to_name_map.count(partition_payload.topic_id) > 0) {
                    const std::string& topic_name = topic_id_to_name_map.at(partition_payload.topic_id);
                    if (topic_info_map.count(topic_name) > 0) {
                        auto& topic_info = topic_info_map.at(topic_name);

                        PartitionInfo partition;
                        partition.id = partition_payload.Partition_ID;
                        partition.leader_id = partition_payload.Leader;
                        partition.leader_epoch = partition_payload.Leader_Epoch;
                        partition.replica_nodes = partition_payload.Replica_Array;
                        partition.isr_nodes = partition_payload.In_Sync_Replica_Array;

                        topic_info->partitions[partition.id] = std::move(partition);
                    }
                }
            }
        }
    }
    return topic_info_map;
}
uint64_t ntohll(uint64_t value) {
#if __BYTE_ORDER == __LITTLE_ENDIAN
    return ((uint64_t)ntohl(value & 0xFFFFFFFF) << 32) | ntohl(value >> 32);
#else
    return value;
#endif
}
uint64_t htonll(uint64_t value) {
#if __BYTE_ORDER == __LITTLE_ENDIAN
    return ((uint64_t)htonl(value & 0xFFFFFFFF) << 32) | htonl(value >> 32);
#else
    return value;
#endif
}
uint32_t read_unsigned_varint(int fd) {
    uint32_t value = 0; // Use unsigned int for value
    int shift = 0;
    uint8_t byte;

    while (true) {
        if (read_n_bytes(fd, (char*)&byte, 1) != 1) {
            fprintf(stderr, "read_unsigned_varint: Error reading byte from file descriptor %d.\n", fd);
            return (uint32_t)-1;
        }

        value |= (byte & 0x7F) << shift;

        if (!(byte & 0x80)) {
            break;
        }

        shift += 7;

        if (shift >= 32) {
            fprintf(stderr, "read_unsigned_varint: VarInt value too large for uint32_t. Shift: %d\n", shift);
            return (uint32_t)-1;
        }
    }
    return value;
}
size_t varint_size_unsigned(uint32_t value) {
    size_t size = 0;
    do {
        value >>= 7;
        size++;
    } while (value > 0);
    return size;
}
int varint_size(int32_t value) {
    uint32_t unsigned_value = (static_cast<uint32_t>(value) << 1) ^ (static_cast<uint32_t>(value) >> 31);
    int size = 0;
    do {
        unsigned_value >>= 7;
        size++;
    } while (unsigned_value != 0);

    if (size == 0) {
        return 1;
    }
    return size;
}
