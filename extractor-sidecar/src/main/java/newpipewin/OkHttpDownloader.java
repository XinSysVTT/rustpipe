package newpipewin;

import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import org.schabi.newpipe.extractor.downloader.Downloader;
import org.schabi.newpipe.extractor.downloader.Response;
import org.schabi.newpipe.extractor.exceptions.ReCaptchaException;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Matches official NewPipe DownloaderImpl behavior:
 * - Preserves NewPipeExtractor's own User-Agent and Content-Type headers (no duplicate User-Agent!)
 * - Sends null MediaType on RequestBody so OkHttp does not clobber application/json with octet-stream
 * - Sets default Firefox User-Agent only if the request did not specify one
 */
public class OkHttpDownloader extends Downloader {
    private static final String DEFAULT_USER_AGENT =
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:140.0) Gecko/20100101 Firefox/140.0";

    private final OkHttpClient client;

    public OkHttpDownloader() {
        this.client = new OkHttpClient.Builder()
                .readTimeout(30, TimeUnit.SECONDS)
                .build();
    }

    @Override
    public Response execute(org.schabi.newpipe.extractor.downloader.Request request)
            throws IOException, ReCaptchaException {
        String httpMethod = request.httpMethod();
        byte[] dataToSend = request.dataToSend();

        RequestBody body = null;
        if (dataToSend != null) {
            body = RequestBody.create(dataToSend, null);
        } else if ("POST".equalsIgnoreCase(httpMethod) || "PUT".equalsIgnoreCase(httpMethod)) {
            body = RequestBody.create(new byte[0], null);
        }

        Request.Builder builder = new Request.Builder()
                .method(httpMethod, body)
                .url(request.url())
                .header("User-Agent", DEFAULT_USER_AGENT);

        for (Map.Entry<String, List<String>> entry : request.headers().entrySet()) {
            String key = entry.getKey();
            List<String> values = entry.getValue();
            if (values == null || values.isEmpty()) continue;
            builder.removeHeader(key);
            for (String value : values) {
                builder.addHeader(key, value);
            }
        }

        try (okhttp3.Response response = client.newCall(builder.build()).execute()) {
            if (response.code() == 429) {
                throw new ReCaptchaException("reCaptcha Challenge requested", request.url());
            }
            String responseBody = response.body() != null ? response.body().string() : "";
            return new Response(
                    response.code(),
                    response.message(),
                    response.headers().toMultimap(),
                    responseBody,
                    response.request().url().toString()
            );
        }
    }
}
