package messaging;
import java.time.Instant;
public final class SwipeMessage {
    public final String eventId, resortID, seasonID, dayID, skierID, liftID, timestamp, serverId;
    public final int vertical, time;
    public SwipeMessage(String id, String resort, String season, String day, String skier,
                        int lift, int feet, int minute, String server) {
        eventId=id; resortID=resort; seasonID=season; dayID=day; skierID=skier;
        liftID=Integer.toString(lift); vertical=feet; time=minute;
        timestamp=Instant.now().toString(); serverId=server;
    }
}
