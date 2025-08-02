#include "help_func.hpp"
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <vector>
ssize_t handle_read_status(const char* field_name, ssize_t expected_bytes, ssize_t actual_bytes) {
    if (actual_bytes == -1) {
        perror(field_name); // Prints system error message
        return -1; // Indicate a read error
    } else if (actual_bytes == 0) {
        fprintf(stderr, "EOF reached while reading %s\n", field_name);
        return -2; // Indicate end of file
    } else if(actual_bytes != expected_bytes) { // actual_bytes > 0 but not equal to expected_bytes
        fprintf(stderr, "Partial read for %s. Expected %zd bytes, got %zd.\n", field_name, expected_bytes, actual_bytes);
        return -1; // Indicate a partial read error
    }
    return 1;
}
ssize_t parse_feature_payload(int fd, Record *rec){
    ssize_t bytes_read_current = 0;
    ssize_t total_bytes_read_for_payload = 0;


    // --- 1. Read feature name length (varint) ---
    uint32_t name_length_varint_val = read_unsigned_varint(fd);
    ssize_t name_length_varint_size = (ssize_t)varint_size_unsigned(name_length_varint_val);
    total_bytes_read_for_payload += name_length_varint_size;


    if (name_length_varint_val < 0) { // Kafka VarInt lengths are typically non-negative, or -1 for null
        fprintf(stderr, "parse_feature_payload: Error: Invalid or null feature name length (VarInt: %d)\n", name_length_varint_val);
        return -1;
    }

    // --- 2. Read feature name content ---
    std::string feature_name;
    if (name_length_varint_val > 0) {
        feature_name.resize(name_length_varint_val-1); // Resize string to hold content
        bytes_read_current = read_n_bytes(fd, feature_name.data(), name_length_varint_val-1);
        if (bytes_read_current != name_length_varint_val-1) {
            fprintf(stderr, "parse_feature_payload: Error reading feature name content. Expected %d, got %zd\n", name_length_varint_val, bytes_read_current);
            return -1;
        }
        total_bytes_read_for_payload += bytes_read_current;
    } else { // name_length_varint_val == 0
        fprintf(stderr, "DEBUG: parse_feature_payload - Feature name length is 0. No content to read.\n");
        feature_name = ""; // Ensure it's an empty string
    }

    // --- 3. Read feature level (Int16) ---
    char buffer_2bytes[2];
    uint16_t temp_16_raw;
    bytes_read_current = read_n_bytes(fd, buffer_2bytes, 2);
    if (bytes_read_current != 2) {
        fprintf(stderr, "parse_feature_payload: Error reading feature level. Expected 2, got %zd\n", bytes_read_current);
        return -1;
    }
    memcpy(&temp_16_raw, buffer_2bytes, 2);
    int16_t feature_level = (int16_t)ntohs(temp_16_raw); // Apply network to host short for 16-bit
    total_bytes_read_for_payload += bytes_read_current;

    rec->payload = Feature_Level_Record{
          .name = std::move(feature_name),
          .Feature_Level = feature_level
      };
    //Tagged Fields Count
    char buffer_1bytes[1];
    bytes_read_current = read_n_bytes(fd, buffer_1bytes, 1);
    if (bytes_read_current != 1) {
        fprintf(stderr, "parse_feature_payload: Error reading tagged fields count. Expected 1, got %zd\n", bytes_read_current);
        return -1;
    }
    total_bytes_read_for_payload++;
    fprintf(stderr, "DEBUG: parse_feature_payload - Finished. Total bytes read for payload: %zd ---\n", total_bytes_read_for_payload);
    return total_bytes_read_for_payload; // Return total bytes successfully read
}
ssize_t parse_topic_payload(int fd, Record *rec){
    ssize_t bytes_read_current = 0;
    ssize_t total_bytes_read = 0;

    // Read feature name length (varint)
    uint32_t name_length_varint_val = read_unsigned_varint(fd);
    total_bytes_read += (ssize_t)varint_size_unsigned(name_length_varint_val); // Add varint size

    if (name_length_varint_val < 0) {
        fprintf(stderr, "Error reading feature name length (varint: %d)\n", name_length_varint_val);
        return -1;
    }

    std::string feature_name;
    feature_name.resize(name_length_varint_val-1);
    bytes_read_current = read_n_bytes(fd, feature_name.data(), name_length_varint_val-1);
    if (bytes_read_current != name_length_varint_val-1) {
        fprintf(stderr, "Error reading feature name. Expected %d, got %zd\n", name_length_varint_val, bytes_read_current);
        return -1;
    }
    total_bytes_read += bytes_read_current;

    // Read Topic UUID (16 bytes)
    char buffer_uuid[16]; // Renamed to avoid clash with buffer_2bytes
    bytes_read_current = read_n_bytes(fd, buffer_uuid, 16);
    if (bytes_read_current != 16) {
        fprintf(stderr, "Error reading Topic UUID. Expected 16, got %zd\n", bytes_read_current);
        return -1;
    }
    total_bytes_read += bytes_read_current;

    //Tagged Fields Count
    char buffer_1bytes[1];
    bytes_read_current = read_n_bytes(fd, buffer_1bytes, 1);
    if (bytes_read_current != 1) {
        fprintf(stderr, "parse_feature_payload: Error reading tagged fields count. Expected 1, got %zd\n", bytes_read_current);
        return -1;
    }
    total_bytes_read++;
    TopicRecordPayload topic_data;
    topic_data.topic_id = KafkaUuid(buffer_uuid);
    topic_data.name = feature_name;
    rec->payload = topic_data;
    return total_bytes_read; // Return total bytes successfully read
}
ssize_t parse_partition_payload(int fd, Record *rec){
    ssize_t bytes_read_current = 0;
    ssize_t total_bytes_read = 0;

    char buffer_4bytes[4];
    char buffer_2bytes[2];
    char buffer_1bytes[1];


    // Read Partition_ID (Int32)
    int32_t Partition_id;
    bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
    if (bytes_read_current != 4) {
        fprintf(stderr, "Error reading Partition_ID. Expected 4, got %zd\n", bytes_read_current);
        return -1;
    }
    memcpy(&Partition_id, buffer_4bytes, 4);
    Partition_id = ntohl(Partition_id); // Apply network to host long for 32-bit
    total_bytes_read += bytes_read_current;

    // Read Topic UUID (16 bytes)
    char buffer_uuid[16]; // Renamed for clarity
    bytes_read_current = read_n_bytes(fd, buffer_uuid, 16);
    if (bytes_read_current != 16) {
        fprintf(stderr, "Error reading Topic UUID in partition payload. Expected 16, got %zd\n", bytes_read_current);
        return -1;
    }
    total_bytes_read += bytes_read_current;

    // Read Length_of_replica_array (UInt32 variant)
    uint32_t Length_of_replica_array = read_unsigned_varint(fd);
    ssize_t varint_size_replica_array = (ssize_t)varint_size_unsigned(Length_of_replica_array);
    if (Length_of_replica_array < 0) {
        fprintf(stderr, "Error reading Length_of_replica_array. got %u\n", Length_of_replica_array); // Changed %zd to %u
        return -1;
    }
    total_bytes_read += varint_size_replica_array;


    uint32_t temp_int32; // Renamed buffer32 to temp_int32 for clarity on usage
    std::vector<int32_t> Replica_Array;
    Replica_Array.reserve(Length_of_replica_array-1); // Pre-allocate to avoid reallocations
    for(uint32_t i = 0; i < Length_of_replica_array-1; i++){ // Changed int to uint32_t for consistency
        bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
        if (bytes_read_current != 4) {
            fprintf(stderr, "Error reading Replica_Array element %u. Expected 4, got %zd\n", i, bytes_read_current);
            return -1;
        }
        memcpy(&temp_int32, buffer_4bytes, 4);
        Replica_Array.push_back(ntohl(temp_int32)); // Convert to host byte order
        total_bytes_read += bytes_read_current;
    }

    uint32_t Length_of_Sync_array = read_unsigned_varint(fd);
    ssize_t varint_size_sync_array = (ssize_t)varint_size_unsigned(Length_of_Sync_array);
    total_bytes_read += varint_size_sync_array; // Add varint size
    if (Length_of_Sync_array < 0) {
        fprintf(stderr, "Error reading Length_of_Sync_array (varint: %u)\n", Length_of_Sync_array); // Changed %zd to %u
        return -1;
    }

    std::vector<int32_t> In_Sync_Replica_Array;
    In_Sync_Replica_Array.reserve(Length_of_Sync_array-1);
    for(uint32_t i = 0; i < Length_of_Sync_array-1; i++){ // Changed int to uint32_t
        bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
        if (bytes_read_current != 4) {
            fprintf(stderr, "Error reading In_Sync_Replica_Array element %u. Expected 4, got %zd\n", i, bytes_read_current);
            return -1;
        }
        memcpy(&temp_int32, buffer_4bytes, 4);
        In_Sync_Replica_Array.push_back(ntohl(temp_int32));
        total_bytes_read += bytes_read_current;
    }

    int32_t Length_of_Removing_Replicas_array = read_unsigned_varint(fd);
    ssize_t varint_size_removing_array = (ssize_t)varint_size_unsigned(Length_of_Removing_Replicas_array);
    total_bytes_read += varint_size_removing_array; // Add varint size
    if (Length_of_Removing_Replicas_array < 0) {
        fprintf(stderr, "Error reading Length_of_Removing_Replicas_array (varint: %d)\n", Length_of_Removing_Replicas_array);
        return -1;
    }

    // Loop to read Removing_Replicas_array elements
    std::vector<int32_t> Removing_Replicas_Array;
    Removing_Replicas_Array.reserve(Length_of_Removing_Replicas_array-1);
    for(int i = 0; i < Length_of_Removing_Replicas_array-1; i++){
        bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
        if (bytes_read_current != 4) {
            fprintf(stderr, "Error reading Removing_Replicas_array element %d. Expected 4, got %zd\n", i, bytes_read_current);
            return -1;
        }
        memcpy(&temp_int32, buffer_4bytes, 4);
        Removing_Replicas_Array.push_back(ntohl(temp_int32));
        total_bytes_read += bytes_read_current;
    }


    int32_t Length_of_Adding_Replicas_array = read_unsigned_varint(fd);
    ssize_t varint_size_adding_array = (ssize_t)varint_size_unsigned(Length_of_Adding_Replicas_array);
    total_bytes_read += varint_size_adding_array; // Add varint size
    if (Length_of_Adding_Replicas_array < 0) {
        fprintf(stderr, "Error reading Length_of_Adding_Replicas_array (varint: %d)\n", Length_of_Adding_Replicas_array);
        return -1;
    }

    std::vector<int32_t> Adding_Replicas_Array;
    Adding_Replicas_Array.reserve(Length_of_Adding_Replicas_array-1);
    for(int i = 0; i < Length_of_Adding_Replicas_array-1; i++){
        fprintf(stderr, "DEBUG: parse_partition_payload - Reading Adding_Replicas_array element %d (4 bytes). File offset: %lld\n", i, (long long)lseek(fd, 0, SEEK_CUR));
        bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
        if (bytes_read_current != 4) {
            fprintf(stderr, "Error reading Adding_Replicas_array element %d. Expected 4, got %zd\n", i, bytes_read_current);
            return -1;
        }
        memcpy(&temp_int32, buffer_4bytes, 4);
        Adding_Replicas_Array.push_back(ntohl(temp_int32));
        total_bytes_read += bytes_read_current;
    }


    // Read Leader (Int32)
    int32_t Leader;
    bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
    if (bytes_read_current != 4) {
        fprintf(stderr, "Error reading Leader. Expected 4, got %zd\n", bytes_read_current);
        return -1;
    }
    memcpy(&Leader, buffer_4bytes, 4);
    Leader = ntohl(Leader);
    total_bytes_read += bytes_read_current;

    // Read Leader_Epoch (Int32)
    int32_t Leader_Epoch;
    bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
    if (bytes_read_current != 4) {
        fprintf(stderr, "Error reading Leader_Epoch. Expected 4, got %zd\n", bytes_read_current);
        return -1;
    }
    memcpy(&Leader_Epoch, buffer_4bytes, 4);
    Leader_Epoch = ntohl(Leader_Epoch);
    total_bytes_read += bytes_read_current;
    fprintf(stderr, "DEBUG: parse_partition_payload - Parsed Leader_Epoch: %d. Bytes added: %zd. Total payload bytes: %zd. File offset: %lld\n",
            Leader_Epoch, bytes_read_current, total_bytes_read, (long long)lseek(fd, 0, SEEK_CUR));

    // Read Partition_Epoch (Int32)
    int32_t Partition_Epoch;
    bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
    if (bytes_read_current != 4) {
        fprintf(stderr, "Error reading Partition_Epoch. Expected 4, got %zd\n", bytes_read_current);
        return -1;
    }
    memcpy(&Partition_Epoch, buffer_4bytes, 4);
    Partition_Epoch = ntohl(Partition_Epoch);
    total_bytes_read += bytes_read_current;

    // Read Length_of_Directories_array (VarInt)
    int32_t Length_of_Directories_array = read_unsigned_varint(fd);
    ssize_t varint_size_directories_array = (ssize_t)varint_size_unsigned(Length_of_Directories_array);
    total_bytes_read += varint_size_directories_array;
    if (Length_of_Directories_array < 0) { // Check will not trigger for uint32_t
        fprintf(stderr, "Error reading Length_of_Directories_array (varint: %d)\n", Length_of_Directories_array);
        return -1;
    }

    std::vector<KafkaUuid> directories; // Initialize empty, then resize if needed
    if (Length_of_Directories_array > 0) {
        directories.reserve(Length_of_Directories_array-1); // Pre-allocate
        for (int i = 0; i < Length_of_Directories_array-1; i++) {
            char uuid_element_buffer[16]; // Buffer for each UUID element
            bytes_read_current = read_n_bytes(fd, uuid_element_buffer, 16);
            if (bytes_read_current != 16) {
                fprintf(stderr, "Error reading UUID #%d in directories array. Expected 16, got %zd.\n", i, bytes_read_current);
                return -1; // Indicate error
            }
            directories.emplace_back(uuid_element_buffer); // Use emplace_back for efficiency
            total_bytes_read += bytes_read_current;
        }
    }

    // Tagged Fields Count
    bytes_read_current = read_n_bytes(fd, buffer_1bytes, 1);
    if (bytes_read_current != 1) {
        fprintf(stderr, "Error reading final byte in partition payload (Tagged Fields Count). Expected 1, got %zd\n", bytes_read_current);
        return -1;
    }
    total_bytes_read += bytes_read_current;
    PartitionRecordPayload partition_data;
    partition_data.topic_id = KafkaUuid(buffer_uuid); // Ensure this buffer is `buffer_uuid` from earlier
    partition_data.Partition_ID = Partition_id;
    partition_data.Length_of_replica_array = Length_of_replica_array;
    partition_data.Length_of_Adding_Replicas_array = Length_of_Adding_Replicas_array;
    partition_data.Length_of_Removing_Replicas_array = Length_of_Removing_Replicas_array;
    partition_data.Leader= Leader;
    partition_data.In_Sync_Replica_Array = In_Sync_Replica_Array; // Assign the actual vector
    partition_data.Partition_Epoch = Partition_Epoch;
    partition_data.Length_of_In_Sync_Replica_array = Length_of_Sync_array;
    partition_data.Leader_Epoch = Leader_Epoch;
    partition_data.directories_array = directories;
    partition_data.Replica_Array = Replica_Array; // Assign the actual vector
    partition_data.Length_of_Directories_array = Length_of_Directories_array; // This will hold the actual count
    rec->payload = partition_data;

    return total_bytes_read; // Return total bytes successfully read
}
int read_record(int fd, Record *rec){
    char buffer_1byte[1];
    char buffer_2bytes[2]; // Not used in snippet but kept from your original
    char buffer_4bytes[4]; // Not used in snippet but kept from your original

    char buffer_8bytes[8]; // Not used in snippet but kept from your original
    ssize_t bytes_read_current;
    ssize_t total_bytes_read_for_record_content = 0; // Renamed for clarity as discussed, tracks content *after* initial length.

    //lenght
    int32_t record_overall_length = read_varint(fd);
    ssize_t record_length_varint_size = (ssize_t)varint_size(record_overall_length);

    if (record_overall_length <= 0) { // Changed to <= 0 for consistency, as 0 is a valid length.
        fprintf(stderr, "read_record: Error reading topics array length or length is 0. Value: %d\n", record_overall_length);
        return 1;
    }
    rec->length = record_overall_length;


    //Attributes
    bytes_read_current = read_n_bytes(fd, buffer_1byte, 1);
    if (bytes_read_current != 1) {
        fprintf(stderr, "read_record: Error reading attributes. Expected 1, Got %zd.\n", bytes_read_current);
        return handle_read_status("attributes", 1, bytes_read_current);
    }
    rec->attributes = buffer_1byte[0];
    total_bytes_read_for_record_content += bytes_read_current;


    //Timestamp Delta
    int32_t timestamp_delta = read_varint(fd);
    ssize_t timestamp_delta_varint_size = (ssize_t)varint_size(timestamp_delta);

    if (timestamp_delta < 0) {
        fprintf(stderr, "read_record: Error reading timestamp_delta. Value: %i \n", timestamp_delta);
        return 1;
    }
    total_bytes_read_for_record_content += timestamp_delta_varint_size;
    rec->timestamp_delta = timestamp_delta;


    //Offset_Delta
    int32_t offset_delta = read_varint(fd);
    ssize_t offset_delta_varint_size = (ssize_t)varint_size(offset_delta);

    if (offset_delta < 0) {
        fprintf(stderr, "read_record: Error reading offset_delta. Value: %i\n", offset_delta);
        return 1;
    }
    total_bytes_read_for_record_content += offset_delta_varint_size;
    rec->offset_delta = offset_delta;

    // Key Length (VarInt)
    int32_t key_lenght_from_variant = read_varint(fd);
    ssize_t key_length_varint_size = (ssize_t)varint_size(key_lenght_from_variant);
    total_bytes_read_for_record_content += 1;
    rec->keylenght = key_lenght_from_variant;

    if (rec->keylenght < -1) {
        fprintf(stderr, "read_record: Error reading key_lenght. Value: %i\n", rec->keylenght);
        return 1;
    }

    if (rec->keylenght != -1) { // If key is not null
        if (rec->keylenght == 0){
            fprintf(stderr, "DEBUG: read_record - Key Length is 0. No key content.\n");
        } else {
            int32_t key_value_read = read_varint(fd); // Reads the actual key VarInt
            ssize_t key_value_varint_size = (ssize_t)varint_size(key_value_read);

            if (key_value_read <= 0) {
                fprintf(stderr, "read_record: Error reading key value. Value: %d\n", key_value_read);
                return 1;
            }
            if (key_value_varint_size != rec->keylenght) {
                fprintf(stderr, "DEBUG: read_record - WARNING: Key Length VarInt (%d) != Actual Key Value VarInt Size (%zd).\n",
                        rec->keylenght, key_value_varint_size);
            }

            key_value_read--; // Your original logic for key
            rec->key = key_value_read; // Assign the processed key value
            total_bytes_read_for_record_content += key_value_varint_size; // Add the bytes for the actual key value
        }
    }


    // Value Length (VarInt)
    int32_t value_lenght = read_varint(fd);
    ssize_t value_length_varint_size = (ssize_t)varint_size(value_lenght);
    total_bytes_read_for_record_content += value_length_varint_size;
    rec->value_lenght = value_lenght;

    if (rec->value_lenght < -1) {
        fprintf(stderr, "read_record: Error reading value_lenght. Value: %i\n", rec->value_lenght);
        return 1;
    }

    ssize_t actual_bytes_read_for_value_content = 0; // Tracks bytes *within* the value content (Frame, Type, Version, Payload)

    if (rec->value_lenght != -1) { // If value is not null
        if (rec->value_lenght == 0) {
            fprintf(stderr, "DEBUG: read_record - Value length is 0. No content to read for value.\n");
        } else {
            //start of reading value
            //Frame version
            bytes_read_current = read_n_bytes(fd, buffer_1byte, 1);
            if (bytes_read_current != 1) {
                fprintf(stderr, "read_record: Error reading value Frame version. Expected 1, Got %zd.\n", bytes_read_current);
                return handle_read_status("frame version", 1, bytes_read_current);
            }
            rec->header.Frame_Version = buffer_1byte[0];
            total_bytes_read_for_record_content += bytes_read_current;
            actual_bytes_read_for_value_content += bytes_read_current;


            //type
            bytes_read_current = read_n_bytes(fd, buffer_1byte, 1);
            if (bytes_read_current != 1) {
                fprintf(stderr, "read_record: Error reading value Header Type. Expected 1, Got %zd.\n", bytes_read_current);
                return handle_read_status("header type", 1, bytes_read_current);
            }
            rec->header.type = buffer_1byte[0];
            total_bytes_read_for_record_content += bytes_read_current;
            actual_bytes_read_for_value_content += bytes_read_current;


            //version
            bytes_read_current = read_n_bytes(fd, buffer_1byte, 1);
            if (bytes_read_current != 1) {
                fprintf(stderr, "read_record: Error reading value Header Version. Expected 1, Got %zd.\n", bytes_read_current);
                return handle_read_status("version", 1, bytes_read_current);
            }
            rec->header.version = buffer_1byte[0];
            total_bytes_read_for_record_content += bytes_read_current;
            actual_bytes_read_for_value_content += bytes_read_current;


            ssize_t payload_bytes_read = 0;
            switch(rec->header.type) {
                case 2: // TopicRecord
                    payload_bytes_read = parse_topic_payload(fd, rec);
                    break;
                case 3: // PartitionRecord
                    payload_bytes_read = parse_partition_payload(fd, rec);
                    break;
                case 12: // FeatureLevelRecord
                    payload_bytes_read = parse_feature_payload(fd, rec);
                    break;
                default:
                    fprintf(stderr, "read_record: Unknown record type in value content: %d (0x%02x). Expected 2, 3, or 12. File offset: %lld\n",
                            rec->header.type, (unsigned char)rec->header.type, (long long)lseek(fd, 0, SEEK_CUR));
                    return 1;
            }

            if (payload_bytes_read == -1) { // Common error check for payload parsers
                fprintf(stderr, "read_record: Error parsing payload for type %d\n", rec->header.type);
                return 1;
            }
            total_bytes_read_for_record_content += payload_bytes_read;
            actual_bytes_read_for_value_content += payload_bytes_read;

            // Validate value content length

            if (rec->value_lenght != actual_bytes_read_for_value_content) {
                fprintf(stderr, "read_record: Value content size mismatch! Expected %d bytes, Actual %zd bytes. File offset: %lld\n",
                        rec->value_lenght, actual_bytes_read_for_value_content, (long long)lseek(fd, 0, SEEK_CUR));
                return 1;
            }
        }
    }
    //last one Headers Array Count
    bytes_read_current = read_n_bytes(fd, buffer_1byte, 1);
    if (bytes_read_current != 1) {
        fprintf(stderr, "read_record: Error reading Headers array count. Expected 1, Got %zd.\n", bytes_read_current);
        return handle_read_status("version", 1, bytes_read_current);
    }
    total_bytes_read_for_record_content += bytes_read_current;

    if (total_bytes_read_for_record_content != rec->length) {
        fprintf(stderr, "read_record: Record overall content length mismatch! Expected %d bytes, Read %zd bytes (from attributes to end). File offset: %lld\n",
                rec->length, total_bytes_read_for_record_content, (long long)lseek(fd, 0, SEEK_CUR));
        return 1;
    }

    return 0; // Success
}

ssize_t read_record_batch_header(int fd, RecordBatch *batch) {
    char buffer_1byte[1];
    char buffer_2bytes[2];
    char buffer_4bytes[4];
    char buffer_8bytes[8];
    ssize_t bytes_read_current;
    ssize_t total_bytes_read = 0; // Tracks bytes read within this function

    uint64_t temp_64_raw;
    uint32_t temp_32_raw;
    uint16_t temp_16_raw;


    // --- 1. base_offset (Int64) ---
    bytes_read_current = read_n_bytes(fd, buffer_8bytes, 8);
    if (bytes_read_current != 8) return handle_read_status("base_offset", 8, bytes_read_current);
    memcpy(&temp_64_raw, buffer_8bytes, 8);
    batch->base_offset = (int64_t)be64toh(temp_64_raw); // Assuming be64toh is correct for big-endian to host
    total_bytes_read += bytes_read_current;

    // --- 2. batch_length (Int32) ---
    bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
    if (bytes_read_current != 4) return handle_read_status("batch_length", 4, bytes_read_current);
    memcpy(&temp_32_raw, buffer_4bytes, 4);
    batch->batch_length = (int32_t)ntohl(temp_32_raw); // Assuming ntohl is correct for network to host
    total_bytes_read += bytes_read_current;

    // --- 3. partition_leader_epoch (Int32) ---
    bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
    if (bytes_read_current != 4) return handle_read_status("partition_leader_epoch", 4, bytes_read_current);
    memcpy(&temp_32_raw, buffer_4bytes, 4);
    batch->partition_leader_epoch = (int32_t)ntohl(temp_32_raw);
    total_bytes_read += bytes_read_current;

    // --- 4. magic_byte (Int8) ---
    bytes_read_current = read_n_bytes(fd, buffer_1byte, 1);
    if (bytes_read_current != 1) return handle_read_status("magic_byte", 1, bytes_read_current);
    batch->magic_byte = buffer_1byte[0];
    total_bytes_read += bytes_read_current;

    // --- 5. crc (Int32) ---
    bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
    if (bytes_read_current != 4) return handle_read_status("crc", 4, bytes_read_current);
    memcpy(&temp_32_raw, buffer_4bytes, 4);
    batch->crc = (int32_t)ntohl(temp_32_raw);
    total_bytes_read += bytes_read_current;

    // --- 6. attributes (Int16) ---
    bytes_read_current = read_n_bytes(fd, buffer_2bytes, 2);
    if (bytes_read_current != 2) return handle_read_status("attributes", 2, bytes_read_current);
    memcpy(&temp_16_raw, buffer_2bytes, 2);
    batch->attributes = (int16_t)ntohs(temp_16_raw);
    total_bytes_read += bytes_read_current;

    // --- 7. last_offset_delta (Int32) ---
    bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
    if (bytes_read_current != 4) return handle_read_status("last_offset_delta", 4, bytes_read_current);
    memcpy(&temp_32_raw, buffer_4bytes, 4);
    batch->last_offset_delta = (int32_t)ntohl(temp_32_raw);
    total_bytes_read += bytes_read_current;

    // --- 8. base_timestamp (Int64) ---
    bytes_read_current = read_n_bytes(fd, buffer_8bytes, 8);
    if (bytes_read_current != 8) return handle_read_status("base_timestamp", 8, bytes_read_current);
    memcpy(&temp_64_raw, buffer_8bytes, 8);
    batch->base_timestamp = (int64_t)be64toh(temp_64_raw);
    total_bytes_read += bytes_read_current;

    // --- 9. max_timestamp (Int64) ---
    bytes_read_current = read_n_bytes(fd, buffer_8bytes, 8);
    if (bytes_read_current != 8) return handle_read_status("max_timestamp", 8, bytes_read_current);
    memcpy(&temp_64_raw, buffer_8bytes, 8);
    batch->max_timestamp = (int64_t)be64toh(temp_64_raw);
    total_bytes_read += bytes_read_current;

    // --- 10. producer_id (Int64) ---
    bytes_read_current = read_n_bytes(fd, buffer_8bytes, 8);
    if (bytes_read_current != 8) return handle_read_status("producer_id", 8, bytes_read_current);
    memcpy(&temp_64_raw, buffer_8bytes, 8);
    batch->producer_id = (int64_t)be64toh(temp_64_raw);
    total_bytes_read += bytes_read_current;

    // --- 11. producer_epoch (Int16) ---
    bytes_read_current = read_n_bytes(fd, buffer_2bytes, 2);
    if (bytes_read_current != 2) return handle_read_status("producer_epoch", 2, bytes_read_current);
    memcpy(&temp_16_raw, buffer_2bytes, 2);
    batch->producer_epoch = (int16_t)ntohs(temp_16_raw);
    total_bytes_read += bytes_read_current;

    // --- 12. base_sequence (Int32) ---
    bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
    if (bytes_read_current != 4) return handle_read_status("base_sequence", 4, bytes_read_current);
    memcpy(&temp_32_raw, buffer_4bytes, 4);
    batch->base_sequence = (int32_t)ntohl(temp_32_raw);
    total_bytes_read += bytes_read_current;

    // --- 13. records_count (Int32) ---
    bytes_read_current = read_n_bytes(fd, buffer_4bytes, 4);
    if (bytes_read_current != 4) return handle_read_status("records_count", 4, bytes_read_current);
    memcpy(&temp_32_raw, buffer_4bytes, 4);
    batch->records_count = (int32_t)ntohl(temp_32_raw);
    total_bytes_read += bytes_read_current;

    // Clear any previous records if reusing the batch object, or ensure it's empty
    batch->records.clear();

    for(int i = 0; i < batch->records_count; ++i) {
        Record new_record; // Create a new Record object
        ssize_t record_bytes = read_record(fd, &new_record); // Call the (now correctly signed) read_record
        if (record_bytes != 0) { // Error or EOF while reading record
            fprintf(stderr, "Error or EOF encountered while reading record %d in batch.\n", i);
            return -1; // Propagate error
        }
        batch->records.push_back(new_record); // Add the parsed record to the vector
    }

    return total_bytes_read;
}
int load(const std::string& log_filepath, RecordBatch *temp_batch) {
    static int fd = -1;
    static bool first = true;

    if (first) {
        fd = open(log_filepath.c_str(), O_RDONLY);
        if (fd < 0) {
            perror("Error opening cluster metadata log file");
            return -1;
        }
        first = false;
    }

    ssize_t bytes_read = read_record_batch_header(fd, temp_batch);
    if (bytes_read == -2) { // EOF or error
        printf("End of cluster metadata log file.\n");
        close(fd);
        return -2;
    } else if (bytes_read < 0) { // Error
        perror("Error reading RecordBatch header");
        close(fd);
        return -1;
    }
    // Success
    return 0;
}
