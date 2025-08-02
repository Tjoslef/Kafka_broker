#include "help_func.hpp"
#include <algorithm>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <netinet/in.h>
#include <unistd.h>
#include <vector>
size_t calculate_topic_Partitions_size(const TopicInfo* info) {
    if (!info) {
        char varint_buffer[5];
        return encode_varint(1, varint_buffer); // Size of CompactUvarint for 0 elements
    }

    size_t total_size = 0;
    char varint_buffer[5]; // Use one buffer for all encode_varint calls

    for (const auto& pair : info->partitions) { // Iterate over map if it's a map
        const auto& partition = pair.second; // Get the PartitionInfo object

        // 1. Partition Index (INT32)
        total_size += 4;
        // 2. Error Code (INT16)
        total_size += 2;
        // 3. Leader ID (INT32)
        total_size += 4;
        // 4. Leader Epoch (INT32)
        total_size += 4;

        // 5. Replica Nodes (Compact Array of INT32)
        total_size += encode_varint(partition.replica_nodes.size() + 1, varint_buffer); // Length of Compact Array
        total_size += partition.replica_nodes.size() * sizeof(int32_t); // Data bytes

        // 6. ISR Nodes (Compact Array of INT32)
        total_size += encode_varint(partition.isr_nodes.size() + 1, varint_buffer); // Length of Compact Array
        total_size += partition.isr_nodes.size() * sizeof(int32_t); // Data bytes

        // 7. Offline Replicas (Compact Array of INT32)
        total_size += 1; // Length of Compact Array

        // 8. Eligible Leader Replicas (Compact Array of INT32)
        total_size += 1 ;// Length of Compact Array

        // 9. Last Known ELR (Compact Array of INT32)
        total_size += 1; // Data bytes


        // 10. Partition Tagged Fields (CompactUvarint for count of tagged fields)
        // Assuming 0 tagged fields, so size is 1 byte for 0.
        total_size += 1;
    }
    return total_size;
}
ssize_t send_topic_partition(const TopicInfo* info,int offset,std::vector<char> *response_buffer){
    if(!info){
        return 0;
    }

    for (const auto& [id, partition] : info->partitions) {
        char error_buffer[2] = {};
        memcpy(response_buffer->data()+offset,error_buffer,sizeof(error_buffer));
        offset += sizeof(error_buffer);
        int32_t network_id = htonl(id);
        memcpy(response_buffer->data() + offset, &network_id, sizeof(id));

        offset += sizeof(id);
        int32_t network_type = htonl(partition.leader_id);
        memcpy(response_buffer->data() + offset, &(network_type), sizeof(id));
        offset += sizeof(partition.leader_id);
        network_type = htonl(partition.leader_epoch);
        memcpy(response_buffer->data() + offset, &(network_type), sizeof(id));
        offset += sizeof(partition.leader_epoch);
        char varint_buf[5];
        size_t varint_bytes = encode_varint(partition.replica_nodes.size()+1, varint_buf);
        memcpy(response_buffer->data() + offset, varint_buf, varint_bytes);
        offset += varint_bytes;

        // 2. Copy each element with byte order conversion
        for (int32_t replica_id : partition.replica_nodes) {
            int32_t be_replica = htonl(replica_id);  // Convert to big-endian
            memcpy(response_buffer->data() + offset, &be_replica, sizeof(be_replica));
            offset += sizeof(be_replica);
        }
        varint_bytes = encode_varint(partition.isr_nodes.size()+1, varint_buf);
        memcpy(response_buffer->data() + offset, varint_buf, varint_bytes);
        offset += varint_bytes;

        // 2. Copy each element with byte order conversion
        for (int32_t node_id : partition.isr_nodes) {
            int32_t be_node_id = htonl(node_id);  // Convert to big-endian
            memcpy(response_buffer->data() + offset, &be_node_id, sizeof(be_node_id));
            offset += sizeof(be_node_id);
        }
        uint8_t array_lenght = 1;
        memcpy(response_buffer->data() + offset,&array_lenght, 1);
        offset += 1;

        memcpy(response_buffer->data() + offset,&array_lenght, 1);
        offset += 1;

        memcpy(response_buffer->data() + offset,&array_lenght, 1);
        offset += 1;

        uint8_t empty_tagged_fields = 0x00;

        memcpy(response_buffer->data() + offset,&empty_tagged_fields, 1);
        offset += 1;
    }
    return offset;
}
int send_mess(int fd,header_struct *header){
       uint8_t empty_tagged_fields = 0x00;
       uint8_t  endUnsigned_variant = 0x00;
       uint16_t error_code_host;
       printf("send mess \n");
       if(header->api_version > 4 || header->api_version < 0){
           error_code_host = 35;
       }else {
           error_code_host = 0;
       }
       uint16_t error_code_network = htons(error_code_host);
       uint32_t throttle_time_ms_host = 0;
       uint32_t throttle_time_ms_network = htonl(throttle_time_ms_host);

       uint16_t api_key_18_host = 18;
       uint16_t api_key_18_network = htons(api_key_18_host);

       uint16_t min_version_0_host = 0;
       uint16_t min_version_0_network = htons(min_version_0_host);

       uint16_t max_version_4_host = 4;
       uint16_t max_version_4_network = htons(max_version_4_host);
       size_t body_length = sizeof(uint32_t) +
                            sizeof(uint16_t); // Error Code (2 bytes
       int32_t varint_array_length_value = 1 + 3;
       char varint_buffer[5];
       size_t varint_bytes_for_array_length = encode_varint(varint_array_length_value, varint_buffer);
       uint16_t api_key_75_host_DTP = 75;
       uint16_t api_key_75_network_DTP = htons(api_key_75_host_DTP);

       uint16_t min_version_0_host_DTP = 0;
       uint16_t min_version_0_network_DTP = htons(min_version_0_host_DTP);

       uint16_t max_version_4_host_DTP = 4;
       uint16_t max_version_4_network_DTP = htons(max_version_4_host_DTP);
       uint16_t api_key_1_host_Fetch = 1;
       uint16_t api_key_1_network_Fetch = htons(api_key_1_host_Fetch);

       uint16_t min_version_0_host_Fetch = 0;
       uint16_t min_version_0_network_Fetch = htons(min_version_0_host_Fetch);

       uint16_t max_version_16_host_Fetch = 16;
       uint16_t max_version_16_network_Fetch = htons(max_version_16_host_Fetch);
       body_length += varint_bytes_for_array_length; // Varint encoded array length (1-5 bytes)
       body_length += sizeof(uint32_t); //throttle_time_ms
       body_length += sizeof(uint16_t); // API Key (2 bytes)
       body_length += sizeof(uint16_t); // Min Version (2 bytes)
       body_length += sizeof(uint16_t); // Max Version (2 bytes)
       body_length += sizeof(uint8_t);
       body_length += sizeof(uint16_t); // API_DTP Key (2 bytes)
       body_length += sizeof(uint16_t); // Min Version_DTP (2 bytes)
       body_length += sizeof(uint16_t); // Max Version_DTP (2 bytes)
       body_length += sizeof(uint8_t);
       body_length += sizeof(uint16_t); // API_Fetch Key (2 bytes)
       body_length += sizeof(uint16_t); // Min Version_Fetch (2 bytes)
       body_length += sizeof(uint16_t); // Max Version_Fetch (2 bytes)
       body_length += sizeof(uint8_t);
       body_length += sizeof(uint8_t);
       uint32_t total_response_size = 4 + body_length;
       uint32_t response_message_length_host = body_length;
       uint32_t response_message_length_network = htonl(response_message_length_host);
       uint32_t correlation_id_network = htonl(header->correlation_id);
       std::vector<char> response_buffer(total_response_size);
       size_t offset = 0;

       memcpy(response_buffer.data()+ offset, &response_message_length_network, sizeof(uint32_t));
       offset += sizeof(uint32_t);

       memcpy(response_buffer.data() + offset, &correlation_id_network, sizeof(uint32_t));
       offset += sizeof(uint32_t);

       memcpy(response_buffer.data()+offset, &error_code_network, sizeof(uint16_t));
       offset += sizeof(uint16_t);


       memcpy(response_buffer.data() + offset, varint_buffer, varint_bytes_for_array_length);
       offset += varint_bytes_for_array_length;

       memcpy(response_buffer.data()+offset, &api_key_18_network, sizeof(uint16_t));
       offset += sizeof(uint16_t);
       memcpy(response_buffer.data()+offset, &min_version_0_network, sizeof(uint16_t));
       offset += sizeof(uint16_t);
       memcpy(response_buffer.data()+ offset, &max_version_4_network, sizeof(uint16_t));
       offset += sizeof(uint16_t);
       memcpy(response_buffer.data() + offset, &empty_tagged_fields, sizeof(uint8_t));
       offset += sizeof(uint8_t);
        memcpy(response_buffer.data()+offset, &api_key_75_network_DTP, sizeof(uint16_t));
        offset += sizeof(uint16_t);
        memcpy(response_buffer.data()+offset, &min_version_0_network_DTP, sizeof(uint16_t));
        offset += sizeof(uint16_t);
        memcpy(response_buffer.data()+ offset, &max_version_4_network_DTP, sizeof(uint16_t));
        offset += sizeof(uint16_t);
        memcpy(response_buffer.data() + offset, &empty_tagged_fields, sizeof(uint8_t));
        offset += sizeof(uint8_t);
        memcpy(response_buffer.data()+offset, &api_key_1_network_Fetch, sizeof(uint16_t));
        offset += sizeof(uint16_t);
        memcpy(response_buffer.data()+offset, &min_version_0_network_Fetch, sizeof(uint16_t));
        offset += sizeof(uint16_t);
        memcpy(response_buffer.data()+ offset, &max_version_16_network_Fetch, sizeof(uint16_t));
        offset += sizeof(uint16_t);
        memcpy(response_buffer.data() + offset, &empty_tagged_fields, sizeof(uint8_t));
        offset += sizeof(uint8_t);
        memcpy(response_buffer.data() + offset, &throttle_time_ms_network, sizeof(uint32_t));
        offset += sizeof(uint32_t);
        memcpy(response_buffer.data() + offset, &empty_tagged_fields, sizeof(uint8_t));
        offset += sizeof(uint8_t);
       if (offset != response_buffer.size()) {
           std::cerr << "Internal Error: Buffer construction mismatch. Expected "
                     << response_buffer.size() << " bytes, but wrote " << offset << ".\n";
           return 1;
       }
       debug_func_hex(response_buffer.data(), 29);
       ssize_t bytes_sent = send_n_bytes(fd, response_buffer.data(), response_buffer.size());
          if (bytes_sent == -1) {
              return 1; // Error
          } else if (bytes_sent != response_buffer.size()) {
              std::cerr << "Warning: Partial send of response. Sent " << bytes_sent << " of " << response_buffer.size() << " bytes.\n";
              return 1; // Partial send is also an error for this simple case
          } else {
              std::cout << "Successfully sent " << bytes_sent << "-byte ApiVersions response\n";
              return 0; // Success
          }
}
ssize_t send_n_bytes(int fd, const char *buf, size_t num) {
    size_t total_sent = 0;
    while (total_sent < num) {
        ssize_t bytes_sent = send(fd, buf + total_sent, num - total_sent, MSG_NOSIGNAL);
        if (bytes_sent == -1) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EPIPE) {
                std::cerr << "Error: Peer closed connection prematurely (EPIPE)." << std::endl;
            } else {
                perror("Error sending response");
            }
            return -1; // Indicate error
        } else if (bytes_sent == 0) {
            std::cerr << "Warning: send returned 0 bytes, connection might be closed or buffer full." << std::endl;
            return -1;
        }
        total_sent += bytes_sent;
    }
    return total_sent;
}
int send_describe_topic_partitions(int fd, header_struct *header, DescribeTopicPartitions *DesTopPar,std::vector<RecordBatch> data) {
    std::map<std::string, std::unique_ptr<TopicInfo>> all_found_topic_info =
          fetch_all_requested_topic_info(DesTopPar->topic_names, data);
    const uint32_t throttle_time_ms = 0;
    const uint8_t is_internal = 0;
    const char uuid[16] = {};
    const uint32_t authorized_ops = htonl(0x00000df8);
    uint32_t body_length = 0;
    body_length += sizeof(uint32_t); // Correlation ID (INT32)
    body_length += sizeof(uint8_t); //tag buffer
    body_length += sizeof(uint32_t); //Throttle Time
    body_length += sizeof(uint8_t); //next cursor
    body_length += sizeof(uint8_t); //tag buffer
    uint16_t error_code = 0;
    const int32_t topic_count = DesTopPar->topic_names.size();
    const int32_t compact_topic_count = topic_count + 1; // +1 for compact array encoding
    char topics_length_varint[5]; // Max 5 bytes for varint
    const size_t topics_length_bytes = encode_varint(compact_topic_count, topics_length_varint);
    body_length += topics_length_bytes;
    // Per-topic components
    for (const auto& topic : DesTopPar->topic_names) {
        body_length += 2; //error code
        const uint32_t name_len = topic.size();
        const int32_t compact_name_len = name_len + 1;
        char name_length_varint[5];
        body_length += encode_varint(compact_name_len, name_length_varint);
        body_length += name_len;
        body_length += 16;
        body_length += 1;
        if(all_found_topic_info.count(topic) > 0){
            body_length += calculate_topic_Partitions_size(all_found_topic_info[topic].get());
            char name_length_varint[5];
            body_length += encode_varint(all_found_topic_info[topic]->partitions.size(), name_length_varint);
        }else {
            const int32_t partition_count = 0;  // No partitions in response
            const int32_t compact_partition_count = partition_count + 1;
            char partitions_length_varint[5];
            body_length += encode_varint(compact_partition_count, partitions_length_varint);
        }
        body_length += 4;  // authorized_operations (INT32)
        body_length += 1;  // tagged_fields (UINT8)
    }
    // 3. Create response buffer
    const uint32_t total_length = 4 + body_length;  // +4 for message length
    std::vector<char> response_buffer(total_length);
    size_t offset = 0;

    // 4. Build response
    // Message length (INT32)
    const uint32_t message_length_network = htonl(body_length);
    memcpy(response_buffer.data() + offset, &message_length_network, 4);
    offset += 4;

    // Correlation ID (INT32)
    const uint32_t correlation_id_network = htonl(header->correlation_id);
    memcpy(response_buffer.data() + offset, &correlation_id_network, 4);
    offset += 4;

    const uint8_t tagged_field1 = 0x00;
    memcpy(response_buffer.data() + offset, &tagged_field1, 1);
    offset += 1;
    // Throttle time (INT32)
    const uint32_t throttle_network = 0x00000000; // Ensure network byte order
    memcpy(response_buffer.data() + offset, &throttle_network, 4);
    offset += 4;


    // Topics array length (varint)

    memcpy(response_buffer.data() + offset, topics_length_varint, topics_length_bytes);
    offset += topics_length_bytes;
    // Topic data
    for (const auto& topic : DesTopPar->topic_names) {
        // Error code (INT16)
        if(all_found_topic_info.count(topic) == 0){
            error_code = 3;
        }
        const uint16_t error_network = htons(error_code);
        memcpy(response_buffer.data() + offset, &error_network, 2);
        offset += 2;
        // Topic name (compact string)
        const uint32_t name_len = topic.size();
        const int32_t compact_name_len = name_len + 1;
        char name_length_varint[5];
        const size_t name_varint_size = encode_varint(compact_name_len, name_length_varint);
        for (size_t i = 0; i < name_varint_size; ++i) {
            printf("%02X ", (unsigned char)name_length_varint[i]);
        }
        printf("\n");
        memcpy(response_buffer.data() + offset, name_length_varint, name_varint_size);
        offset += name_varint_size;

        memcpy(response_buffer.data() + offset, topic.data(), name_len);
        offset += name_len;

        // Topic ID (UUID)
        if(all_found_topic_info.count(topic) == 0){
        memcpy(response_buffer.data() + offset, uuid, 16);
        offset += 16;
        }else {
            memcpy(response_buffer.data() + offset, all_found_topic_info[topic]->id.bytes, 16);
            printf("uuid : %s",all_found_topic_info[topic]->id.to_string().c_str());
            offset += 16;
        }
        // is_internal (BOOLEAN)
        memcpy(response_buffer.data() + offset, &is_internal, 1);
        offset += 1;
        if(all_found_topic_info.count(topic) > 0){
            const int32_t compact_partition_count = all_found_topic_info[topic]->partitions.size()+1;
            char partitions_length_varint[5];
            const size_t partitions_varint_size = encode_varint(compact_partition_count, partitions_length_varint);
            memcpy(response_buffer.data() + offset, partitions_length_varint, partitions_varint_size);
            offset += partitions_varint_size;
            for (size_t i = 0; i < partitions_varint_size; ++i) {
                printf("%02X ", (unsigned char)partitions_length_varint[i]);
            }
            offset = send_topic_partition(all_found_topic_info[topic].get(), offset,&response_buffer);
        }else {
            // Partitions array length (varint)
            const int32_t compact_partition_count = 1;  // 0 partitions -> 0+1=1
            char partitions_length_varint[5];
            const size_t partitions_varint_size = encode_varint(compact_partition_count, partitions_length_varint);
            memcpy(response_buffer.data() + offset, partitions_length_varint, partitions_varint_size);
            offset += partitions_varint_size;

        }
        // Authorized operations (INT32)
        memcpy(response_buffer.data() + offset, &authorized_ops, 4);
        offset += 4;

        // Tagged fields (UINT8)
        const uint8_t tagged_field = 0x00;
        memcpy(response_buffer.data() + offset, &tagged_field, 1);
        offset += 1;
    }
    const uint8_t next_cursor= 0xff;
    memcpy(response_buffer.data() + offset, &next_cursor, 1);
    offset += 1;
    const uint8_t tagged_field = 0x00;
    memcpy(response_buffer.data() + offset, &tagged_field, 1);
    offset += 1;
    std::cout << "Buffer construction error: Expected "
                      << total_length << " bytes, wrote " << offset << "\n";
    // 5. Validate and send
    if (offset != total_length) {
        std::cerr << "Buffer construction error: Expected "
                  << total_length << " bytes, wrote " << offset << "\n";
        return 1;
    }
    printf("DEBUG: Calling debug_func_hex.\n");
    // 6. Send response
    debug_func_hex(response_buffer.data(), total_length);
    ssize_t bytes_sent = send_n_bytes(fd, response_buffer.data(), response_buffer.size());
       if (bytes_sent == -1) {
           return 1; // Error
       } else if (bytes_sent != response_buffer.size()) {
           std::cerr << "Warning: Partial send of response. Sent " << bytes_sent << " of " << response_buffer.size() << " bytes.\n";
           return 1; // Partial send is also an error for this simple case
       } else {
           std::cout << "Successfully sent " << bytes_sent << "-byte ApiVersions response\n";
           return 0; // Success
       }

    std::cout << "Successfully sent " << total_length
              << "-byte DescribeTopicPartitions response\n";
    return 0;
}
int send_fetch(int fd, const FetchRequest& fetch_request, const header_struct& header) {
    size_t body_length = 0;

    // HEADER FIELDS
    body_length += 4; // correlation_id (int32)
    body_length += 1; // tag_buffer (varint, usually 0)

    // BODY FIELDS
    body_length += 4; // throttle_time_ms (int32)
    body_length += 2; // error_code (int16)
    body_length += 4; // session_id (int32)

    // Topics compact array header
    char topics_length_varint[5];
    size_t topics_length_bytes = encode_varint(fetch_request.topics.size() + 1, topics_length_varint);
    body_length += topics_length_bytes;

    // For each topic
    std::vector<std::vector<char>> partition_varints;
    for (const auto& topic : fetch_request.topics) {
        body_length += 16; // topic_id (UUID)

        // Partitions compact array header
        char partitions_length_varint[5];
        size_t partitions_length_bytes = encode_varint(topic.partitions.size() + 1, partitions_length_varint);
        body_length += partitions_length_bytes;
        partition_varints.push_back(std::vector<char>(partitions_length_varint, partitions_length_varint + partitions_length_bytes));

        // Each partition
        body_length += topic.partitions.size() * (
            4 +  // partition index (int32)
            2 +  // error_code (int16)
            8 +  // high_watermark (int64)
            8 +  // last_stable_offset (int64)
            8 +  // log_start_offset (int64)
            1 +  // aborted_transactions (empty compact array)
            4 +  // preferred_read_replica (int32)
            1 +  // record_set (empty compact bytes)
            1    // partition tagged fields (varint)
        );
        // topic tagged fields (varint)
        body_length += 1;
    }

    // response tagged fields (varint)
    body_length += 1;

    std::vector<char> response_buffer(body_length);
    size_t offset = 0;

    // HEADER
    int32_t correlation_id_network = htonl(header.correlation_id);
    memcpy(response_buffer.data() + offset, &correlation_id_network, 4); offset += 4;

    uint8_t tag_buffer = 0; // Header tag buffer
    memcpy(response_buffer.data() + offset, &tag_buffer, 1); offset += 1;

    // BODY
    int32_t throttle_time_ms = 0;
    int16_t error_code = 0;
    int32_t session_id = 0;
    int32_t throttle_time_ms_network = htonl(throttle_time_ms);
    int16_t error_code_network = htons(error_code);
    int32_t session_id_network = htonl(session_id);

    memcpy(response_buffer.data() + offset, &throttle_time_ms_network, 4); offset += 4;
    memcpy(response_buffer.data() + offset, &error_code_network, 2); offset += 2;
    memcpy(response_buffer.data() + offset, &session_id_network, 4); offset += 4;

    // Topics compact array header
    memcpy(response_buffer.data() + offset, topics_length_varint, topics_length_bytes); offset += topics_length_bytes;

    // Topics and partitions
    size_t topic_idx = 0;
    for (const auto& topic : fetch_request.topics) {
        memcpy(response_buffer.data() + offset, topic.topic_id.bytes, 16); offset += 16;

        // partitions compact array header
        const auto& partitions_varint = partition_varints[topic_idx++];
        memcpy(response_buffer.data() + offset, partitions_varint.data(), partitions_varint.size());
        offset += partitions_varint.size();

        for (const auto& partition : topic.partitions) {
            int32_t partition_index_network = htonl(partition.partition);
            memcpy(response_buffer.data() + offset, &partition_index_network, 4); offset += 4;

            memcpy(response_buffer.data() + offset, &error_code_network, 2); offset += 2;

            int64_t high_watermark_network = htonll(0);
            memcpy(response_buffer.data() + offset, &high_watermark_network, 8); offset += 8;

            int64_t last_stable_offset_network = htonll(0);
            memcpy(response_buffer.data() + offset, &last_stable_offset_network, 8); offset += 8;

            int64_t log_start_offset_network = htonll(0);
            memcpy(response_buffer.data() + offset, &log_start_offset_network, 8); offset += 8;

            uint8_t aborted_transactions_empty = 1;
            memcpy(response_buffer.data() + offset, &aborted_transactions_empty, 1); offset += 1;

            int32_t preferred_read_replica_network = htonl(-1);
            memcpy(response_buffer.data() + offset, &preferred_read_replica_network, 4); offset += 4;

            uint8_t record_set_empty = 1;
            memcpy(response_buffer.data() + offset, &record_set_empty, 1); offset += 1;

            uint8_t partition_tagged_fields = 0;
            memcpy(response_buffer.data() + offset, &partition_tagged_fields, 1); offset += 1;
        }
        uint8_t topic_tagged_fields = 0;
        memcpy(response_buffer.data() + offset, &topic_tagged_fields, 1); offset += 1;
    }

    uint8_t response_tagged_fields = 0;
    memcpy(response_buffer.data() + offset, &response_tagged_fields, 1); offset += 1;
    // Sanity check
    if (offset != body_length) {
        std::cerr << "Buffer construction error: Expected " << body_length << " bytes, wrote " << offset << "\n";
        return 1;
    }

    std::cerr << "Buffer construction error: Expected " << body_length << " bytes, wrote " << offset << "\n";
    ssize_t bytes_sent = send_n_bytes(fd, response_buffer.data(), body_length);
    if (bytes_sent == -1 || (size_t)bytes_sent != response_buffer.size()) {
        std::cerr << "Failed to send response body\n";
        return 1;
    }
    std::cerr << "Buffer construction : Expected " << body_length << " bytes, wrote " << offset << "\n";
    printf("DEBUG: Calling debug_func_hex.\n");
    // 6. Send response
    debug_func_hex(response_buffer.data(), body_length);
    return 0;
}
