#include "help_func.hpp"
#include <cstdio>
#include <cstdlib>
int client(int client_fd ,std::vector<RecordBatch> data){
    header_struct header_data;
    DescribeTopicPartitions desc_top_par_data;
    FetchRequest fetch_request;
    while (true) {
        header_data.correlation_id=0;
        desc_top_par_data.topic_names.clear();
        desc_top_par_data.topic_name_length.clear();

        int num = read_header(client_fd, &header_data, &desc_top_par_data,&fetch_request);

        if (num == 1) { // Error reading header (e.g., read_n_bytes failed)
            fprintf(stderr, "error while reading a header: client function returning error.\n");
            // Break from the loop; connection is likely in a bad state.
            break;
        } else if (num == -1) {
            printf("Connection closed gracefully by client.\n");
            break;
        }

        printf("Received correlation ID: %u\n", header_data.correlation_id);

        if (header_data.api_key == 75) {
            send_describe_topic_partitions(client_fd, &header_data, &desc_top_par_data,data);
        } else if (header_data.api_key == 18) { // ApiVersions API Key
            printf("Handling ApiVersions request.\n");
            send_mess(client_fd, &header_data);
        } else if (header_data.api_key == 1) {
            printf("Handling fetch request");
            send_fetch(client_fd,fetch_request,header_data);
            printf("after handling fetch request");
        }else {
            fprintf(stderr, "Warning: Unhandled API Key %hu for response logic. Request body should have been skipped by read_header.\n", header_data.api_key);
        }
        printf("Debug print: Request processed, waiting for next.\n");
    }

    close(client_fd);
    return 0;
}
