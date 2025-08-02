#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <netdb.h>
#include <netinet/in.h>
#include <string>
#include <bits/stdc++.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <vector>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <netinet/in.h>
#include <sys/stat.h>
#include <fcntl.h>
struct header_struct{
    uint32_t message_length;
    uint16_t api_key;
    uint16_t api_version;
    uint32_t correlation_id;
    uint16_t cliend_id_lenght;
    std::string client_id;
    std::vector<char> message_body;
    };

struct DescribeTopicPartitions {
    uint16_t api_version;
    uint32_t correlation_id;
    int16_t length;
    std::string client_id;
    std::vector<std::uint32_t> topic_name_length;
    std::vector<std::string> topic_names;
    uint8_t number_of_Topic;
    uint32_t response_partition_limit;
    uint8_t cursor;
    uint16_t cliend_id_lenght;
};
// Represents a UUID in Kafka format
struct KafkaUuid {
    uint8_t bytes[16];

    KafkaUuid() { memset(bytes, 0, 16); }
    KafkaUuid(const uint8_t* data) { if (data) memcpy(bytes, data, 16); else memset(bytes, 0, 16); }
    KafkaUuid(const char* data) { if (data) memcpy(bytes, data, 16); else memset(bytes, 0, 16); }

    bool operator<(const KafkaUuid& other) const {
        return memcmp(bytes, other.bytes, 16) < 0;
    }

    bool operator==(const KafkaUuid& other) const {
        return memcmp(bytes, other.bytes, 16) == 0;
    }

    std::string to_string() const {
        char uuid_str[37];
        snprintf(uuid_str, sizeof(uuid_str),
                 "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
                 bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
                 bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15]);
        return std::string(uuid_str);
    }
};

// Metadata record header (common to all record types)
struct MetadataRecordHeader {
    int32_t type;
    uint8_t Frame_Version;
    int32_t version;
};

// Payload for topic metadata records
struct TopicRecordPayload {
    KafkaUuid topic_id;
    std::string name;
    int16_t Feature_Level;
};

struct PartitionRecordPayload {
    int32_t Partition_ID;
    KafkaUuid topic_id;
    int32_t Length_of_replica_array;
    std::vector<int32_t> Replica_Array;
    int32_t Length_of_In_Sync_Replica_array;
    std::vector<int32_t> In_Sync_Replica_Array;
    int32_t Length_of_Removing_Replicas_array;
    int32_t Length_of_Adding_Replicas_array;
    int32_t Leader;
    int32_t Leader_Epoch;
    int32_t Partition_Epoch;
    int32_t Length_of_Directories_array;
    std::vector<KafkaUuid> directories_array;

};
struct Feature_Level_Record {
    std::string name;
    int16_t Feature_Level;
};
struct Record {
    MetadataRecordHeader header;  // Metadata header
    std::variant<               // Payload content
        TopicRecordPayload,
        PartitionRecordPayload,
        Feature_Level_Record
    > payload;
    int32_t key;
    int32_t value_lenght;
    int32_t keylenght;
    int32_t length;
    int8_t attributes;
    int64_t timestamp_delta;
    int32_t offset_delta;
};

// Represents a batch of records
struct RecordBatch {
    int64_t base_offset;
    int32_t batch_length;
    int32_t partition_leader_epoch;
    int8_t magic_byte;
    int32_t crc;
    int16_t attributes;
    int32_t last_offset_delta;
    int64_t base_timestamp;
    int64_t max_timestamp;
    int64_t producer_id;
    int16_t producer_epoch;
    int32_t base_sequence;
    int32_t records_count;
    std::vector<Record> records;  // Contains individual records
};

// Partition information structure
struct PartitionInfo {
    int32_t id;
    int32_t leader_id;
    int32_t leader_epoch;
    std::vector<int32_t> replica_nodes;
    std::vector<int32_t> isr_nodes;
    std::vector<int32_t> offline_replicas;
};
// Topic information structure
struct TopicInfo {
    std::string name;
    KafkaUuid id;
    std::map<int32_t, PartitionInfo> partitions;
};
struct ForgottenTopicsData {
    KafkaUuid topic_id;
    std::vector<int32_t> partitions;
    int32_t partitions_count;
};
struct PartitionFetchRequest {
    int32_t partition;
    int32_t current_leader_epoch;
    int64_t fetch_offset;
    int32_t last_fetched_epoch;
    int64_t log_start_offset;
    int32_t partition_max_bytes;
};

struct TopicFetchRequest {
    KafkaUuid topic_id;
    std::vector<PartitionFetchRequest>partitions;
    int32_t partitions_count;
};
struct FetchRequest {
    int32_t max_wait_ms;
    int32_t min_bytes;
    int32_t max_bytes;
    int8_t  isolation_level;
    int32_t session_id;
    int32_t session_epoch;
    std::vector<TopicFetchRequest> topics;
    int32_t topics_count;
    std::vector<ForgottenTopicsData> forgotten_topics_data;
    int32_t forgotten_topics_data_count;
    std::string name;
};


int send_mess(int fd,header_struct *header);
int read_header(int fd,header_struct *header,DescribeTopicPartitions *DescTopPar,FetchRequest *fetch_request);
void debug_func_hex(const char *response_buffer, int num);
int reading_mess(int fd,header_struct *header);
ssize_t send_n_bytes(int fd, const char *buf, size_t num);
size_t encode_varint(int32_t value, char* buffer);
int client(int client_fd ,std::vector<RecordBatch> data);
int32_t read_varint(int fd);
int reading_DescribeTopicPartition(int fd,header_struct *header, DescribeTopicPartitions *DesTopPar);
int send_describe_topic_partitions(int fd, header_struct *header, DescribeTopicPartitions *DesTopPar ,std::vector<RecordBatch> data);
ssize_t read_n_bytes(int fd,char *buf,size_t num);
int load(const std::string& log_filepath,RecordBatch *temp_batch);
int varint_size(int32_t value);
void print_bytes_debug(const char* label, const char* buffer, size_t count);
size_t varint_size_unsigned(uint32_t value);
uint32_t read_unsigned_varint(int fd);
std::map<std::string, std::unique_ptr<TopicInfo>> fetch_all_requested_topic_info( const std::vector<std::string>& requested_topic_names,
   const std::vector<RecordBatch>& data);
int send_fetch(int fd, const FetchRequest& fetch_request,const header_struct& header);
int parsingFetch(int client_fd, FetchRequest* fetch_request,const header_struct& header);
uint64_t ntohll(uint64_t value);
uint64_t htonll(uint64_t value);
