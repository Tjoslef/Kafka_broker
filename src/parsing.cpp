#include "help_func.hpp"
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <endian.h>
#include <iostream>
#include <netinet/in.h>
ssize_t read_n_bytes(int fd,char *buf,size_t num){
    size_t count = 0;
    while (count < num) {
        ssize_t bytes = read(fd,buf+count,num-count);
        if(bytes == -1){
            if(errno == EINTR) continue;
            perror("read_n_bytes error");
            return -1;
        }else if (bytes == 0) {
            perror("connection close to early");
            return -1;
        }
        count += bytes;
    }
    return count;
}
int read_header(int fd, header_struct *header, DescribeTopicPartitions *DescTopPar,FetchRequest *fetch_request){
    char len_bytes[4];
    char correlation_id_bytes[4];
    ssize_t bytes_read;

    // 1. Read Message Length (INT32)
    bytes_read = read_n_bytes(fd, len_bytes, 4);
    if (bytes_read == -1) {
        fprintf(stderr, "error in reading message length returning 1\n");
        return 1; // Indicate error
    } else if (bytes_read == 0) {
        return -1; // Indicate connection close
    }
    memcpy(&(header->message_length), len_bytes, 4);
    header->message_length = ntohl(header->message_length);

    unsigned char api_key_bytes[2];
    bytes_read = read_n_bytes(fd, reinterpret_cast<char*>(api_key_bytes), 2);
    if (bytes_read != 2) {
        return (bytes_read == 0 ? -1 : 1); }
    printf("DEBUG: Raw API Key Bytes: %02x %02x\n", api_key_bytes[0], api_key_bytes[1]);
    memcpy(&(header->api_key), api_key_bytes, 2);
    header->api_key = ntohs(header->api_key);
    printf("DEBUG: API Key after ntohs: %hu (0x%hx)\n", header->api_key, header->api_key);

    // 3. Read API Version (INT16)
    unsigned char api_version_bytes[2];
    bytes_read = read_n_bytes(fd, reinterpret_cast<char*>(api_version_bytes), 2);
    if (bytes_read != 2) {
        return (bytes_read == 0 ? -1 : 1); }
    printf("DEBUG: Raw API Version Bytes: %02x %02x\n", api_version_bytes[0], api_version_bytes[1]);
    memcpy(&(header->api_version), api_version_bytes, 2);
    header->api_version = ntohs(header->api_version);
    printf("DEBUG: API Version after ntohs: %hu (0x%hx)\n", header->api_version, header->api_version);
    memcpy(&(header->api_version), api_version_bytes, 2);
    header->api_version = ntohs(header->api_version);
    // 4. Read Correlation ID (INT32)
    bytes_read = read_n_bytes(fd, correlation_id_bytes, 4);
    if (bytes_read != 4) {
        fprintf(stderr, "error in reading correlation_id\n");
        return 1;
    }
    memcpy(&(header->correlation_id), correlation_id_bytes, 4);
    header->correlation_id = ntohl(header->correlation_id);
    // Debug prints for header values

    uint16_t client_id_len_network;
    bytes_read = read_n_bytes(fd, (char*)&client_id_len_network, 2);
    if (bytes_read != 2) {
        fprintf(stderr, "Error reading client ID length\n");
        return 1;
    }
    uint16_t client_id_len = ntohs(client_id_len_network);
    DescTopPar->cliend_id_lenght = client_id_len; // Store actual length
    size_t size_id;
    if (client_id_len == 0xFFFF) {
        DescTopPar->client_id = "";
        DescTopPar->cliend_id_lenght = 0;
        printf("  Client ID: (NULL)\n");
    } else {
        std::vector<char> client_id_buffer(client_id_len);
        bytes_read = read_n_bytes(fd, client_id_buffer.data(), client_id_len);
        size_id = bytes_read;
        if (bytes_read != client_id_len) {
            fprintf(stderr, "Error reading client ID string: Expected %hu, got %zd\n",
                    client_id_len, bytes_read);
            return 1;
        }
        DescTopPar->client_id.assign(client_id_buffer.data(), client_id_len);
        printf("  Client ID: '%s'\n", DescTopPar->client_id.c_str());
    }

    size_t header_plus_client_id_size = 4 /*msg_len*/ + 2 /*api_key*/ + 2 /*api_version*/ + 4 /*corr_id*/ + 2 /*client_id_len*/+ size_id;
    // Now, read the request body based on the API Key
    if (header->api_key == 75) { // DescribeTopicPartitions API Key
        if (reading_DescribeTopicPartition(fd,header,DescTopPar) != 0) {
            fprintf(stderr, "Error in reading DescribeTopicPartitions request body\n");
            return 1;
        }
    }else if (header->api_key == 1) {
        printf("handling api_key =1 \n");
        printf("header size: %lu",header_plus_client_id_size);
        if(parsingFetch(fd,fetch_request,*header) != 0){
            fprintf(stderr, "Error in reading Fetch request body\n");
            return 1;
        }
    }
    else {

        printf("in else part \n");
        size_t header_plus_client_id_size = 4 /*msg_len*/ + 2 /*api_key*/ + 2 /*api_version*/ + 4 /*corr_id*/ + 2 /*client_id_len*/;
        if (client_id_len != 0xFFFF) { // If client ID was not NULL
             header_plus_client_id_size += client_id_len;
        }

        size_t remaining_request_body_bytes = header->message_length+4 - header_plus_client_id_size;
        if (remaining_request_body_bytes > 0) {
            fprintf(stderr, "Warning: Unhandled API Key %hu. Skipping %lu remaining bytes of request body.\n",
                    header->api_key, remaining_request_body_bytes);
            std::vector<char> dummy_buffer(remaining_request_body_bytes);
            if (read_n_bytes(fd, dummy_buffer.data(), remaining_request_body_bytes) != remaining_request_body_bytes) {
                fprintf(stderr, "Error skipping unhandled request body\n");
                return 1;
            }
        }
    }

    return 0; // Success
}
int reading_DescribeTopicPartition(int fd, header_struct *header, DescribeTopicPartitions *DesTopPar) {
    ssize_t bytes_read;
    char buffer[4]; // Reusable buffer for fixed-size reads
    char empty;
    if(read_n_bytes(fd,&empty,1) != 1){
        fprintf(stderr, "Error reading topics array length\n");
        return 1;
    }
    // Read topics array (compact format)
    int32_t array_length = read_unsigned_varint(fd);
    if (array_length <= 0) {
        fprintf(stderr, "Error reading topics array length\n");
        return 1;
    }
    array_length--;
    DesTopPar->number_of_Topic = array_length;
    for (int i = 0; i < array_length; ++i) {

        // Read topic name length
        int32_t name_length_varint = read_unsigned_varint(fd);
        if (name_length_varint < 0) {
            fprintf(stderr, "Error reading topic name length\n");
            return 1;
        }
        int32_t name_length = name_length_varint - 1;
        std::vector<char> name_buffer(name_length);
        if (read_n_bytes(fd, name_buffer.data(), name_length) != name_length) {
            fprintf(stderr, "Error reading topic name\n");
            return 1;
        }
        std::string topic_name_str(name_buffer.data(), name_length);
        DesTopPar->topic_names.emplace_back(name_buffer.data(), name_length);
        DesTopPar->topic_name_length.push_back(name_length);

        char buffer1[1];
        bytes_read = read_n_bytes(fd,buffer1, 1);
        if (bytes_read != 1) {
            fprintf(stderr, "Error reading` tag buffer\n");
            return 1;
        }
    }

    bytes_read = read_n_bytes(fd, buffer, 4);
    if (bytes_read != 4) {
        fprintf(stderr, "Error reading partition limit\n");
        return 1;
    }
    memcpy(&DesTopPar->response_partition_limit, buffer, 4);
    DesTopPar->response_partition_limit = ntohl(DesTopPar->response_partition_limit);

    char buffer2[2];
    bytes_read = read_n_bytes(fd,buffer2, 1);
    if (bytes_read != 1) {
        fprintf(stderr, "Error reading cursor and tag buffer\n");
        return 1;
    }
    printf("after reading \n");
    return 0;

}
int32_t read_varint(int fd) {
    int32_t value = 0;
    int shift = 0;
    uint8_t byte;
    while (true) {
        if (read_n_bytes(fd, (char*)&byte, 1) != 1) return -1;
        value |= (byte & 0x7F) << shift;
        if (!(byte & 0x80)) break;
        shift += 7;
        if (shift >= 35) {
            return -1;
        }
    }
    int32_t decoded_signed_value = (value >> 1) ^ (-(value & 1));
    return decoded_signed_value;
}
// Partition parsing
ssize_t parse_partition_to_fetch(int client_fd, PartitionFetchRequest& partition) {
    ssize_t byte_reads;
    size_t bytes_processed_in_func = 0;
    char buffer_32[4];
    char buffer_64[8];
    uint32_t temp_uint32;
    uint64_t temp_uint64;

    // 1. partition_index (INT32)
    byte_reads = read_n_bytes(client_fd, buffer_32, 4);
    if (byte_reads != 4) {
        std::cerr << "Error reading partition_index: Expected 4 bytes, got " << byte_reads << "\n";
        return -1;
    }
    bytes_processed_in_func += byte_reads;
    memcpy(&temp_uint32, buffer_32, 4);
    partition.partition = (int32_t)ntohl(temp_uint32);

    // 2. current_leader_epoch (INT32)
    byte_reads = read_n_bytes(client_fd, buffer_32, 4);
    if (byte_reads != 4) {
        std::cerr << "Error reading current_leader_epoch: Expected 4 bytes, got " << byte_reads << "\n";
        return -1;
    }
    bytes_processed_in_func += byte_reads;
    memcpy(&temp_uint32, buffer_32, 4);
    partition.current_leader_epoch = (int32_t)ntohl(temp_uint32);

    // 3. fetch_offset (INT64)
    byte_reads = read_n_bytes(client_fd, buffer_64, 8);
    if (byte_reads != 8) {
        std::cerr << "Error reading fetch_offset: Expected 8 bytes, got " << byte_reads << "\n";
        return -1;
    }
    bytes_processed_in_func += byte_reads;
    memcpy(&temp_uint64, buffer_64, 8);
    partition.fetch_offset = (int64_t)ntohll(temp_uint64);

    // 4. last_fetched_epoch (INT32)
    byte_reads = read_n_bytes(client_fd, buffer_32, 4);
    if (byte_reads != 4) {
        std::cerr << "Error reading last_fetched_epoch: Expected 4 bytes, got " << byte_reads << "\n";
        return -1;
    }
    bytes_processed_in_func += byte_reads;
    memcpy(&temp_uint32, buffer_32, 4);
    partition.last_fetched_epoch = (int32_t)ntohl(temp_uint32);

    // 5. log_start_offset (INT64)
    byte_reads = read_n_bytes(client_fd, buffer_64, 8);
    if (byte_reads != 8) {
        std::cerr << "Error reading log_start_offset: Expected 8 bytes, got " << byte_reads << "\n";
        return -1;
    }
    bytes_processed_in_func += byte_reads;
    memcpy(&temp_uint64, buffer_64, 8);
    partition.log_start_offset = (int64_t)ntohll(temp_uint64);

    // 6. partition_max_bytes (INT32)
    byte_reads = read_n_bytes(client_fd, buffer_32, 4);
    if (byte_reads != 4) {
        std::cerr << "Error reading partition_max_bytes: Expected 4 bytes, got " << byte_reads << "\n";
        return -1;
    }
    bytes_processed_in_func += byte_reads;
    memcpy(&temp_uint32, buffer_32, 4);
    partition.partition_max_bytes = (int32_t)ntohl(temp_uint32);

    // 7. tagged fields (UNSIGNED VARINT, typically 0)
    int32_t tagged_fields = read_unsigned_varint(client_fd);
    if (tagged_fields != 0) {
        std::cerr << "Warning: Partition entry received unexpected tagged fields: " << tagged_fields << "\n";
    }
    bytes_processed_in_func += varint_size(tagged_fields);

    return bytes_processed_in_func;
}

int parsingFetch(int client_fd, FetchRequest* fetch_request,const header_struct& header) {
    char buffer_32[4];
    char buffer_8[1];
    ssize_t byte_reads;
    uint32_t temp_uint32;
    uint8_t temp_uint8;
    size_t total_read = 0;

    // max_wait_ms
    byte_reads = read_n_bytes(client_fd, buffer_32, 4);
    if (byte_reads != 4) {
        std::cerr << "Error reading max_wait_ms: " << byte_reads << " vs 4\n";
        return -1;
    }
    total_read += byte_reads;
    memcpy(&temp_uint32, buffer_32, 4);
    fetch_request->max_wait_ms = (int32_t)ntohl(temp_uint32);

    // min_bytes
    byte_reads = read_n_bytes(client_fd, buffer_32, 4);
    if (byte_reads != 4) {
        std::cerr << "Error reading min_bytes: " << byte_reads << " vs 4\n";
        return -1;
    }
    total_read += byte_reads;
    memcpy(&temp_uint32, buffer_32, 4);
    fetch_request->min_bytes = (int32_t)ntohl(temp_uint32);

    // max_bytes
    byte_reads = read_n_bytes(client_fd, buffer_32, 4);
    if (byte_reads != 4) {
        std::cerr << "Error reading max_bytes: " << byte_reads << " vs 4\n";
        return -1;
    }
    total_read += byte_reads;
    memcpy(&temp_uint32, buffer_32, 4);
    fetch_request->max_bytes = (int32_t)ntohl(temp_uint32);

    // isolation_level
    byte_reads = read_n_bytes(client_fd, buffer_8, 1);
    if (byte_reads != 1) {
        std::cerr << "Error reading isolation_level: " << byte_reads << " vs 1\n";
        return -1;
    }
    total_read += byte_reads;
    memcpy(&temp_uint8, buffer_8, 1);
    fetch_request->isolation_level = temp_uint8;

    // session_id
    byte_reads = read_n_bytes(client_fd, buffer_32, 4);
    if (byte_reads != 4) {
        std::cerr << "Error reading session_id: " << byte_reads << " vs 4\n";
        return -1;
    }
    total_read += byte_reads;
    memcpy(&temp_uint32, buffer_32, 4);
    fetch_request->session_id = (int32_t)ntohl(temp_uint32);

    // session_epoch
    byte_reads = read_n_bytes(client_fd, buffer_32, 4);
    if (byte_reads != 4) {
        std::cerr << "Error reading session_epoch: " << byte_reads << " vs 4\n";
        return -1;
    }
    total_read += byte_reads;
    memcpy(&temp_uint32, buffer_32, 4);
    fetch_request->session_epoch = (int32_t)ntohl(temp_uint32);

    // topics array (compact array)
    int32_t topics_length_varint = read_unsigned_varint(client_fd);
    if (topics_length_varint < 0) {
        std::cerr << "Error reading topics array length\n";
        return -1;
    }
    int32_t topics_length = std::max(0, topics_length_varint - 1); // Fix: never negative
    total_read += varint_size(topics_length_varint);
    fetch_request->topics.reserve(topics_length);

    for (int i = 0; i < topics_length; ++i) {
        fetch_request->topics.emplace_back();
        auto& topic = fetch_request->topics.back();

        // topic_id (UUID, 16 bytes)
        char buffer_uuid[16];
        byte_reads = read_n_bytes(client_fd, buffer_uuid, 16);
        if (byte_reads != 16) {
            std::cerr << "Error reading Topic UUID. Expected 16, got " << byte_reads << "\n";
            return -1;
        }
        total_read += byte_reads;
        memcpy(topic.topic_id.bytes, buffer_uuid, 16);

        // partitions array (compact array)
        int32_t partitions_length_varint = read_unsigned_varint(client_fd);
        if (partitions_length_varint < 0) {
            std::cerr << "Error reading partitions array length\n";
            return -1;
        }
        int32_t partitions_length = std::max(0, partitions_length_varint - 1);
        total_read += varint_size(partitions_length_varint);
        topic.partitions.reserve(partitions_length);

        for (int j = 0; j < partitions_length; ++j) {
            topic.partitions.emplace_back();
            ssize_t partition_bytes = parse_partition_to_fetch(client_fd, topic.partitions.back());
            if (partition_bytes < 0) {
                std::cerr << "Error parsing partition\n";
                return -1;
            }
            total_read += partition_bytes;
        }

        // topic tagged fields (UNSIGNED VARINT, typically 0)
        int32_t topic_tagged_fields = read_unsigned_varint(client_fd);
        if (topic_tagged_fields != 0) {
            std::cerr << "Warning: Topic entry received unexpected tagged fields: " << topic_tagged_fields << "\n";
        }
        total_read += varint_size(topic_tagged_fields);
    }
    // forgotten_topics_data array (compact array)
    int32_t forgotten_topics_length_varint = read_unsigned_varint(client_fd);
    if (forgotten_topics_length_varint < 0) {
        std::cerr << "Error reading forgotten_topics_data array length\n";
        return -1;
    }
    int32_t forgotten_topics_length = std::max(0, forgotten_topics_length_varint - 1); // Fix: never negative
    total_read += varint_size_unsigned(forgotten_topics_length_varint);
    fetch_request->forgotten_topics_data.reserve(forgotten_topics_length);

    for (int i = 0; i < forgotten_topics_length; ++i) {
        fetch_request->forgotten_topics_data.emplace_back();
        auto& for_topic = fetch_request->forgotten_topics_data.back();

        // topic_id (UUID, 16 bytes)
        char buffer_uuid[16];
        byte_reads = read_n_bytes(client_fd, buffer_uuid, 16);
        if (byte_reads != 16) {
            std::cerr << "Error reading Forgotten Topic UUID. Expected 16, got " << byte_reads << "\n";
            return -1;
        }
        total_read += byte_reads;
        memcpy(for_topic.topic_id.bytes, buffer_uuid, 16);

        // partitions_count (INT32)
        byte_reads = read_n_bytes(client_fd, buffer_32, 4);
        if (byte_reads != 4) {
            std::cerr << "Error reading forgotten topic partitions_count: " << byte_reads << " vs 4\n";
            return -1;
        }
        total_read += byte_reads;
        memcpy(&temp_uint32, buffer_32, 4);
        for_topic.partitions_count = (int32_t)ntohl(temp_uint32);

        // forgotten topic tagged fields (UNSIGNED VARINT, typically 0)
        int32_t forgotten_tagged_fields = read_unsigned_varint(client_fd);
        if (forgotten_tagged_fields != 0) {
            std::cerr << "Warning: Forgotten topic entry received unexpected tagged fields: " << forgotten_tagged_fields << "\n";
        }
        total_read += varint_size(forgotten_tagged_fields);
    }

    // name (COMPACT_STRING: length as varint, then bytes)
    int32_t name_length_varint = read_unsigned_varint(client_fd);
    if (name_length_varint < 0) {
        std::cerr << "Error reading name length\n";
        return -1;
    }
    int32_t name_length = std::max(0, name_length_varint - 1);
    total_read += varint_size_unsigned(name_length_varint);
    if (name_length+1 >= 0) {
        std::vector<char> name_buffer(name_length);
        if (read_n_bytes(client_fd, name_buffer.data(), name_length) != name_length) {
            std::cerr << "Error reading name string\n";
            return -1;
        }
        fetch_request->name.assign(name_buffer.data(), name_length);
        total_read += name_length+1;
    }
    int32_t request_tagged_fields = read_unsigned_varint(client_fd);
    if (request_tagged_fields != 0) {
        std::cerr << "Warning: Request received unexpected tagged fields: " << request_tagged_fields << "\n";
    }
    total_read += varint_size(request_tagged_fields);
    printf("total read : %lu",total_read);

    return 0;
}
