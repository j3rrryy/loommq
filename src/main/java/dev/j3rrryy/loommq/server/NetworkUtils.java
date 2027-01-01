package dev.j3rrryy.loommq.server;

import java.net.InetSocketAddress;
import java.net.SocketAddress;

import io.netty.channel.Channel;
import lombok.experimental.UtilityClass;

@UtilityClass
public final class NetworkUtils {

    public static String remoteAddress(Channel channel) {
        SocketAddress address = channel.remoteAddress();
        if (address instanceof InetSocketAddress inet) {
            String ip = inet.getAddress().getHostAddress();
            return ip + ":" + inet.getPort();
        }
        return String.valueOf(address);
    }

    public static String ip(Channel channel) {
        if (channel.remoteAddress() instanceof InetSocketAddress inet) {
            return String.valueOf(inet.getAddress());
        }
        return "unknown";
    }

}
