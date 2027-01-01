package newpipewin;

import com.google.gson.Gson;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import org.schabi.newpipe.extractor.InfoItem;
import org.schabi.newpipe.extractor.NewPipe;
import org.schabi.newpipe.extractor.ServiceList;
import org.schabi.newpipe.extractor.StreamingService;
import org.schabi.newpipe.extractor.channel.ChannelInfo;
import org.schabi.newpipe.extractor.channel.ChannelInfoItem;
import org.schabi.newpipe.extractor.channel.tabs.ChannelTabInfo;
import org.schabi.newpipe.extractor.comments.CommentsInfo;
import org.schabi.newpipe.extractor.kiosk.KioskInfo;
import org.schabi.newpipe.extractor.linkhandler.ListLinkHandler;
import org.schabi.newpipe.extractor.playlist.PlaylistInfoItem;
import org.schabi.newpipe.extractor.search.SearchInfo;
import org.schabi.newpipe.extractor.stream.AudioStream;
import org.schabi.newpipe.extractor.stream.StreamInfo;
import org.schabi.newpipe.extractor.stream.StreamInfoItem;
import org.schabi.newpipe.extractor.stream.StreamSegment;
import org.schabi.newpipe.extractor.stream.SubtitlesStream;
import org.schabi.newpipe.extractor.stream.VideoStream;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

/**
 * JSON CLI wrapper around NewPipeExtractor.
 * Commands:
 *   ping
 *   search <query> [all|videos|channels|playlists]
 *   trending
 *   stream <url>
 *   channel <url>
 *   feed <channelUrl>
 *   comments <url>
 */
public class Main {
    private static final Gson GSON = new Gson();
    private static final Pattern CHANNEL_ID_PATTERN = Pattern.compile("/channel/(UC[a-zA-Z0-9_-]{22})");

    public static void main(String[] args) {
        System.setOut(new PrintStream(System.out, true, StandardCharsets.UTF_8));
        if (args.length == 1 && "--stdin-json".equals(args[0])) {
            try (InputStreamReader reader = new InputStreamReader(System.in, StandardCharsets.UTF_8)) {
                String[] parsed = GSON.fromJson(reader, String[].class);
                args = parsed != null ? parsed : new String[0];
            } catch (Exception e) {
                printError("Invalid --stdin-json payload: " + e.getMessage());
                System.exit(1);
            }
        }
        if (args.length == 0) {
            printError("Usage: sidecar <ping|search|trending|stream|channel|feed|comments> [arg] | --stdin-json");
            System.exit(1);
        }

        try {
            String command = args[0];
            if (command == null || command.isBlank()) {
                throw new IllegalArgumentException("Missing command");
            }
            NewPipe.init(new OkHttpDownloader());
            StreamingService youtube = ServiceList.YouTube;

            switch (command) {
                case "ping" -> {
                    Map<String, Object> out = Map.of("ok", true, "service", youtube.getServiceInfo().getName());
                    System.out.println(GSON.toJson(out));
                }
                case "search" -> {
                    if (args.length < 2) throw new IllegalArgumentException("Missing query");
                    String filter = args.length >= 3 ? args[2].toLowerCase() : "all";
                    List<String> contentFilters = switch (filter) {
                        case "videos" -> List.of("videos");
                        case "channels" -> List.of("channels");
                        case "playlists" -> List.of("playlists");
                        default -> Collections.emptyList();
                    };
                    SearchInfo info = SearchInfo.getInfo(
                            youtube,
                            youtube.getSearchQHFactory().fromQuery(args[1], contentFilters, "")
                    );
                    List<Map<String, Object>> items = new ArrayList<>();
                    for (InfoItem item : info.getRelatedItems()) {
                        if (item instanceof StreamInfoItem s) {
                            items.add(streamItemToMap(s));
                        } else if (item instanceof ChannelInfoItem c) {
                            Map<String, Object> m = new HashMap<>();
                            m.put("itemType", "channel");
                            m.put("name", c.getName());
                            m.put("url", c.getUrl());
                            m.put("uploaderName", c.getSubscriberCount() >= 0
                                    ? c.getSubscriberCount() + " subscribers" : "Channel");
                            m.put("uploaderUrl", c.getUrl());
                            m.put("duration", 0L);
                            items.add(m);
                        } else if (item instanceof PlaylistInfoItem p) {
                            Map<String, Object> m = new HashMap<>();
                            m.put("itemType", "playlist");
                            m.put("name", p.getName());
                            m.put("url", p.getUrl());
                            m.put("uploaderName", p.getUploaderName() != null ? p.getUploaderName() : "Playlist");
                            m.put("uploaderUrl", p.getUploaderUrl());
                            m.put("duration", p.getStreamCount());
                            items.add(m);
                        }
                    }
                    System.out.println(GSON.toJson(Map.of("ok", true, "items", items)));
                }
                case "trending" -> {
                    String kioskUrl = youtube.getKioskList().getDefaultKioskExtractor().getUrl();
                    KioskInfo info = KioskInfo.getInfo(youtube, kioskUrl);
                    List<Map<String, Object>> items = new ArrayList<>();
                    for (StreamInfoItem s : info.getRelatedItems()) {
                        items.add(streamItemToMap(s));
                    }
                    System.out.println(GSON.toJson(Map.of("ok", true, "items", items)));
                }
                case "stream" -> {
                    if (args.length < 2) throw new IllegalArgumentException("Missing stream URL");
                    StreamInfo info = StreamInfo.getInfo(youtube, args[1]);

                    List<Map<String, Object>> videoStreams = new ArrayList<>();
                    for (VideoStream vs : info.getVideoOnlyStreams()) {
                        String u = vs.getContent();
                        if (u == null || u.isBlank() || !vs.isUrl()) continue;
                        Map<String, Object> m = new HashMap<>();
                        m.put("url", u);
                        m.put("resolution", vs.getResolution() != null ? vs.getResolution() : "unknown");
                        m.put("isVideoOnly", true);
                        videoStreams.add(m);
                    }
                    for (VideoStream vs : info.getVideoStreams()) {
                        String u = vs.getContent();
                        if (u == null || u.isBlank() || !vs.isUrl()) continue;
                        Map<String, Object> m = new HashMap<>();
                        m.put("url", u);
                        m.put("resolution", vs.getResolution() != null ? vs.getResolution() : "unknown");
                        m.put("isVideoOnly", false);
                        videoStreams.add(m);
                    }
                    if (videoStreams.isEmpty() && info.getHlsUrl() != null && !info.getHlsUrl().isBlank()) {
                        Map<String, Object> m = new HashMap<>();
                        m.put("url", info.getHlsUrl());
                        m.put("resolution", "auto");
                        m.put("isVideoOnly", false);
                        videoStreams.add(m);
                    }

                    List<Map<String, Object>> audioStreams = new ArrayList<>();
                    for (AudioStream as : info.getAudioStreams()) {
                        String u = as.getContent();
                        if (u == null || u.isBlank() || !as.isUrl()) continue;
                        Map<String, Object> m = new HashMap<>();
                        m.put("url", u);
                        m.put("bitrate", as.getAverageBitrate());
                        m.put("trackName", as.getAudioTrackName() != null ? as.getAudioTrackName() : "");
                        m.put("locale", as.getAudioLocale() != null ? as.getAudioLocale().toLanguageTag() : "");
                        m.put("trackType", as.getAudioTrackType() != null ? as.getAudioTrackType().name() : "");
                        audioStreams.add(m);
                    }

                    List<Map<String, Object>> subtitles = new ArrayList<>();
                    for (SubtitlesStream sub : info.getSubtitles()) {
                        String ext = sub.getExtension() != null ? sub.getExtension() : "";
                        if (!ext.equalsIgnoreCase("vtt") && !ext.equalsIgnoreCase("srt") && !ext.equalsIgnoreCase("ttml")) {
                            continue;
                        }
                        Map<String, Object> m = new HashMap<>();
                        m.put("url", sub.getContent());
                        m.put("language", sub.getDisplayLanguageName() != null ? sub.getDisplayLanguageName() : sub.getLanguageTag());
                        m.put("languageTag", sub.getLanguageTag() != null ? sub.getLanguageTag() : "");
                        m.put("autoGenerated", sub.isAutoGenerated());
                        m.put("format", ext);
                        subtitles.add(m);
                    }

                    List<Map<String, Object>> related = new ArrayList<>();
                    for (var item : info.getRelatedItems()) {
                        if (item instanceof StreamInfoItem s) {
                            related.add(streamItemToMap(s));
                        }
                    }

                    List<Map<String, Object>> chapters = new ArrayList<>();
                    if (info.getStreamSegments() != null) {
                        for (StreamSegment seg : info.getStreamSegments()) {
                            Map<String, Object> cm = new HashMap<>();
                            cm.put("title", seg.getTitle() != null ? seg.getTitle() : "");
                            cm.put("startSeconds", seg.getStartTimeSeconds());
                            chapters.add(cm);
                        }
                    }

                    String desc = "";
                    if (info.getDescription() != null && info.getDescription().content() != null) {
                        desc = stripHtml(info.getDescription().content());
                    }

                    // Fallback: parse "0:00 Chapter Title" / "1:23:45 Chapter Title" lines from description
                    if (chapters.isEmpty() && !desc.isEmpty()) {
                        Pattern tsPat = Pattern.compile("^(?:(\\d{1,2}):)?(\\d{1,2}):(\\d{2})\\s+[-–—:|]?\\s*(.+)$");
                        for (String line : desc.split("\\r?\\n")) {
                            Matcher tm = tsPat.matcher(line.trim());
                            if (tm.matches()) {
                                int h = tm.group(1) != null ? Integer.parseInt(tm.group(1)) : 0;
                                int m = Integer.parseInt(tm.group(2));
                                int s = Integer.parseInt(tm.group(3));
                                String title = tm.group(4).trim();
                                if (m < 60 && s < 60 && !title.isEmpty()) {
                                    Map<String, Object> cm = new HashMap<>();
                                    cm.put("title", title);
                                    cm.put("startSeconds", h * 3600 + m * 60 + s);
                                    chapters.add(cm);
                                }
                            }
                        }
                        if (chapters.size() < 2) {
                            chapters.clear();
                        } else {
                            chapters.sort(java.util.Comparator.comparingInt(c -> ((Number) c.get("startSeconds")).intValue()));
                        }
                    }

                    Map<String, Object> out = new HashMap<>();
                    out.put("ok", true);
                    out.put("title", info.getName());
                    out.put("uploader", info.getUploaderName());
                    out.put("uploaderUrl", info.getUploaderUrl());
                    out.put("duration", info.getDuration());
                    out.put("viewCount", info.getViewCount());
                    out.put("likeCount", info.getLikeCount());
                    out.put("uploadDate", info.getTextualUploadDate() != null ? info.getTextualUploadDate() : "");
                    out.put("description", desc);
                    out.put("videoStreams", videoStreams);
                    out.put("audioStreams", audioStreams);
                    out.put("subtitles", subtitles);
                    out.put("chapters", chapters);
                    out.put("related", related);
                    System.out.println(GSON.toJson(out));
                }
                case "channel" -> {
                    if (args.length < 2) throw new IllegalArgumentException("Missing channel URL");
                    ChannelInfo info = ChannelInfo.getInfo(youtube, args[1]);
                    String chUrl = info.getUrl() != null ? info.getUrl() : args[1];
                    String chName = info.getName() != null ? info.getName() : "";

                    List<Map<String, Object>> videos = new ArrayList<>();
                    List<Map<String, Object>> shorts = new ArrayList<>();
                    ListLinkHandler videosTab = null;
                    ListLinkHandler shortsTab = null;
                    if (info.getTabs() != null) {
                        for (ListLinkHandler tab : info.getTabs()) {
                            List<String> filters = tab.getContentFilters();
                            if (filters == null) continue;
                            for (String f : filters) {
                                String fl = f != null ? f.toLowerCase() : "";
                                if (videosTab == null && fl.equals("videos")) {
                                    videosTab = tab;
                                } else if (shortsTab == null && fl.equals("shorts")) {
                                    shortsTab = tab;
                                }
                            }
                        }
                    }
                    if (videosTab != null) {
                        try {
                            ChannelTabInfo tabInfo = ChannelTabInfo.getInfo(youtube, videosTab);
                            for (InfoItem item : tabInfo.getRelatedItems()) {
                                if (item instanceof StreamInfoItem s) {
                                    videos.add(channelStreamToMap(s, chUrl, chName, s.isShortFormContent()));
                                }
                            }
                        } catch (Exception ignored) {}
                    }
                    if (shortsTab != null) {
                        try {
                            ChannelTabInfo tabInfo = ChannelTabInfo.getInfo(youtube, shortsTab);
                            for (InfoItem item : tabInfo.getRelatedItems()) {
                                if (item instanceof StreamInfoItem s) {
                                    shorts.add(channelStreamToMap(s, chUrl, chName, true));
                                }
                            }
                        } catch (Exception ignored) {}
                    }
                    if (videos.isEmpty()) {
                        try {
                            Matcher m = CHANNEL_ID_PATTERN.matcher(chUrl);
                            if (m.find()) {
                                videos = fetchRssFeed(m.group(1), chUrl);
                            }
                        } catch (Exception ignored) {}
                    }

                    Map<String, Object> out = new HashMap<>();
                    out.put("ok", true);
                    out.put("name", info.getName());
                    out.put("url", chUrl);
                    out.put("subscriberCount", info.getSubscriberCount());
                    out.put("description", info.getDescription() != null ? info.getDescription() : "");
                    out.put("videos", videos);
                    out.put("shorts", shorts);
                    System.out.println(GSON.toJson(out));
                }
                case "feed" -> {
                    if (args.length < 2) throw new IllegalArgumentException("Missing channel URL");
                    String channelUrl = args[1];
                    String channelId = extractChannelId(channelUrl, youtube);
                    List<Map<String, Object>> items = fetchRssFeed(channelId, channelUrl);
                    System.out.println(GSON.toJson(Map.of("ok", true, "channelId", channelId, "items", items)));
                }
                case "comments" -> {
                    if (args.length < 2) throw new IllegalArgumentException("Missing stream URL");
                    CommentsInfo info = CommentsInfo.getInfo(youtube, args[1]);
                    List<Map<String, Object>> comments = new ArrayList<>();
                    for (var c : info.getRelatedItems()) {
                        Map<String, Object> m = new HashMap<>();
                        m.put("author", c.getUploaderName() != null ? c.getUploaderName() : "");
                        m.put("text", c.getCommentText() != null && c.getCommentText().content() != null
                                ? stripHtml(c.getCommentText().content()) : "");
                        m.put("likeCount", c.getLikeCount());
                        comments.add(m);
                    }
                    System.out.println(GSON.toJson(Map.of("ok", true, "comments", comments)));
                }
                default -> {
                    printError("Unknown command: " + command);
                    System.exit(1);
                }
            }
        } catch (Exception e) {
            printError(e.getClass().getSimpleName() + ": " + e.getMessage());
            System.exit(1);
        }
    }

    private static Map<String, Object> streamItemToMap(StreamInfoItem s) {
        Map<String, Object> m = new HashMap<>();
        m.put("itemType", "stream");
        m.put("name", s.getName());
        m.put("url", s.getUrl());
        m.put("uploaderName", s.getUploaderName());
        m.put("uploaderUrl", s.getUploaderUrl());
        m.put("duration", s.getDuration());
        m.put("viewCount", s.getViewCount());
        m.put("isShort", s.isShortFormContent());
        return m;
    }

    private static Map<String, Object> channelStreamToMap(StreamInfoItem s, String channelUrl, String channelName, boolean forceShort) {
        Map<String, Object> m = new HashMap<>();
        String url = s.getUrl() != null ? s.getUrl() : "";
        boolean isShort = forceShort || s.isShortFormContent() || url.contains("/shorts/");
        m.put("url", url);
        m.put("channelUrl", channelUrl);
        m.put("title", s.getName() != null ? s.getName() : "");
        m.put("uploader", s.getUploaderName() != null && !s.getUploaderName().isEmpty() ? s.getUploaderName() : channelName);
        m.put("duration", Math.max(0L, s.getDuration()));
        m.put("viewCount", Math.max(0L, s.getViewCount()));
        long publishedAt = 0L;
        try {
            if (s.getUploadDate() != null && s.getUploadDate().offsetDateTime() != null) {
                publishedAt = s.getUploadDate().offsetDateTime().toEpochSecond();
            }
        } catch (Exception ignored) {}
        m.put("publishedAt", publishedAt);
        m.put("uploadDateText", s.getTextualUploadDate() != null ? s.getTextualUploadDate() : "");
        m.put("isShort", isShort);
        return m;
    }

    private static String stripHtml(String html) {
        return html
                .replaceAll("(?i)<br\\s*/?>", "\n")
                .replaceAll("(?i)</p>", "\n")
                .replaceAll("<[^>]+>", "")
                .replace("&amp;", "&")
                .replace("&lt;", "<")
                .replace("&gt;", ">")
                .replace("&quot;", "\"")
                .replace("&#39;", "'")
                .replace("&apos;", "'")
                .trim();
    }

    private static String extractChannelId(String channelUrl, StreamingService youtube) throws Exception {
        if (channelUrl == null || channelUrl.isBlank()) {
            throw new IllegalArgumentException("Empty channel URL");
        }
        Matcher m = CHANNEL_ID_PATTERN.matcher(channelUrl);
        if (m.find()) {
            return m.group(1);
        }
        ChannelInfo info = ChannelInfo.getInfo(youtube, channelUrl);
        String resolvedUrl = info.getUrl();
        if (resolvedUrl != null) {
            Matcher rm = CHANNEL_ID_PATTERN.matcher(resolvedUrl);
            if (rm.find()) {
                return rm.group(1);
            }
        }
        throw new IllegalStateException("Could not resolve channel ID for " + channelUrl);
    }

    private static List<Map<String, Object>> fetchRssFeed(String channelId, String channelUrl) throws Exception {
        OkHttpClient client = new OkHttpClient.Builder()
                .readTimeout(20, TimeUnit.SECONDS)
                .build();
        String rssUrl = "https://www.youtube.com/feeds/videos.xml?channel_id=" + channelId;
        Request req = new Request.Builder()
                .url(rssUrl)
                .header("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
                .build();
        try (okhttp3.Response resp = client.newCall(req).execute()) {
            if (!resp.isSuccessful() || resp.body() == null) {
                throw new IllegalStateException("RSS fetch failed with HTTP " + resp.code());
            }
            String xml = resp.body().string();
            DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
            dbf.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            dbf.setFeature("http://xml.org/sax/features/external-general-entities", false);
            dbf.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            dbf.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
            dbf.setXIncludeAware(false);
            dbf.setExpandEntityReferences(false);
            Document doc = dbf.newDocumentBuilder()
                    .parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
            doc.getDocumentElement().normalize();

            NodeList entries = doc.getElementsByTagName("entry");
            List<Map<String, Object>> items = new ArrayList<>();
            for (int i = 0; i < entries.getLength(); i++) {
                Element el = (Element) entries.item(i);
                String videoId = textOf(el, "yt:videoId");
                String title = textOf(el, "title");
                String author = textOf(el, "name");
                String publishedStr = textOf(el, "published");
                long publishedAt = 0;
                if (!publishedStr.isEmpty()) {
                    try {
                        publishedAt = Instant.parse(publishedStr).getEpochSecond();
                    } catch (Exception ignored) {}
                }
                if (!videoId.isEmpty()) {
                    boolean isShort = false;
                    NodeList links = el.getElementsByTagName("link");
                    for (int li = 0; li < links.getLength(); li++) {
                        Element linkEl = (Element) links.item(li);
                        String href = linkEl.getAttribute("href");
                        if (href != null && href.contains("/shorts/")) {
                            isShort = true;
                            break;
                        }
                    }
                    Map<String, Object> item = new HashMap<>();
                    item.put("url", "https://www.youtube.com/watch?v=" + videoId);
                    item.put("channelUrl", channelUrl);
                    item.put("title", title);
                    item.put("uploader", author);
                    item.put("duration", 0L);
                    item.put("publishedAt", publishedAt);
                    item.put("isShort", isShort);
                    items.add(item);
                }
            }
            return items;
        }
    }

    private static String textOf(Element parent, String tag) {
        NodeList nodes = parent.getElementsByTagName(tag);
        if (nodes.getLength() > 0 && nodes.item(0) != null) {
            return nodes.item(0).getTextContent().trim();
        }
        return "";
    }

    private static void printError(String message) {
        String safe = message != null ? message : "Unknown error";
        System.out.println(GSON.toJson(Map.of("ok", false, "error", safe)));
    }
}
