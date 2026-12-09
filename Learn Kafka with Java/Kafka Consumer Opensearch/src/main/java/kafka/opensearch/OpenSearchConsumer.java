package kafka.opensearch;

import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.client.DefaultConnectionKeepAliveStrategy;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestClient;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.indices.GetIndexRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;

public class OpenSearchConsumer {

    public static RestHighLevelClient createOpenSearchClient() {
        String connString = "http://localhost:9200";
        // String connString = "https://<user>:<password>@<your-bonsai-host>:443";

        URI connUri = URI.create(connString);
        String userInfo = connUri.getUserInfo();

        if (userInfo == null) {
            // REST client without security
            return new RestHighLevelClient(
                    RestClient.builder(new HttpHost(connUri.getHost(), connUri.getPort(), "http")));
        }

        // REST client with security
        String[] auth = userInfo.split(":");

        CredentialsProvider cp = new BasicCredentialsProvider();
        cp.setCredentials(AuthScope.ANY, new UsernamePasswordCredentials(auth[0], auth[1]));

        return new RestHighLevelClient(
                RestClient.builder(new HttpHost(connUri.getHost(), connUri.getPort(), connUri.getScheme()))
                        .setHttpClientConfigCallback(httpAsyncClientBuilder -> httpAsyncClientBuilder
                                .setDefaultCredentialsProvider(cp)
                                .setKeepAliveStrategy(new DefaultConnectionKeepAliveStrategy())));
    }

    public static void main(String[] args) throws Exception {
        Logger log = LoggerFactory.getLogger(OpenSearchConsumer.class.getSimpleName());

        // first create an opensearch client
        try (RestHighLevelClient openSearchClient = createOpenSearchClient()) {

            // create the index if it doesn't exist yet
            boolean exists = openSearchClient.indices()
                    .exists(new GetIndexRequest("wikimedia"), RequestOptions.DEFAULT);
            log.info("Connected to OpenSearch. Index 'wikimedia' exists: {}", exists);

            // create kafka client

            // main code logic
        }
        // client is closed automatically here
    }
}