package org.telegram.owpengram;

import com.neovisionaries.ws.client.WebSocket;
import com.neovisionaries.ws.client.WebSocketAdapter;
import com.neovisionaries.ws.client.WebSocketException;
import com.neovisionaries.ws.client.WebSocketFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;

/**
 * Bridges the native tgnet TCP socket to OwpenGram's MTProto-over-WebSocket
 * endpoint. The native stack still creates and encrypts the normal MTProto
 * obfuscated2 stream; this class only transports that byte stream in binary
 * WebSocket messages.
 */
public final class WebSocketTcpBridge {
    private static final String ENDPOINT = "wss://tg.redmitu.loc.cc/apiws";
    private static final int CONNECT_TIMEOUT_MS = 15000;
    private static final int BUFFER_SIZE = 32768;

    private static ServerSocket listener;
    private static int localPort = -1;

    private WebSocketTcpBridge() {
    }

    public static synchronized int ensureStarted() {
        if (listener != null && !listener.isClosed() && localPort > 0) {
            return localPort;
        }
        try {
            ServerSocket server = new ServerSocket(0, 32, InetAddress.getByName("127.0.0.1"));
            server.setReuseAddress(true);
            listener = server;
            localPort = server.getLocalPort();
            Thread acceptThread = new Thread(() -> acceptLoop(server), "RedMituGram-WS-bridge");
            acceptThread.setDaemon(true);
            acceptThread.start();
            return localPort;
        } catch (IOException e) {
            throw new IllegalStateException("Unable to start local WebSocket bridge", e);
        }
    }

    private static void acceptLoop(ServerSocket server) {
        while (!server.isClosed()) {
            try {
                Socket socket = server.accept();
                socket.setTcpNoDelay(true);
                Thread worker = new Thread(() -> bridge(socket), "RedMituGram-WS-session");
                worker.setDaemon(true);
                worker.start();
            } catch (IOException e) {
                if (!server.isClosed()) {
                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }
    }

    private static void bridge(Socket tcp) {
        final Object outputLock = new Object();
        final WebSocket[] wsRef = new WebSocket[1];
        try {
            WebSocket ws = new WebSocketFactory()
                    .setConnectionTimeout(CONNECT_TIMEOUT_MS)
                    .createSocket(ENDPOINT)
                    .setSubprotocol("binary")
                    .addListener(new WebSocketAdapter() {
                        @Override
                        public void onBinaryMessage(WebSocket websocket, byte[] binary) {
                            try {
                                synchronized (outputLock) {
                                    OutputStream output = tcp.getOutputStream();
                                    output.write(binary);
                                    output.flush();
                                }
                            } catch (IOException e) {
                                try {
                                    tcp.close();
                                } catch (IOException ignored) {
                                }
                            }
                        }

                        @Override
                        public void onDisconnected(WebSocket websocket,
                                                   com.neovisionaries.ws.client.WebSocketFrame serverCloseFrame,
                                                   com.neovisionaries.ws.client.WebSocketFrame clientCloseFrame,
                                                   boolean closedByServer) {
                            try {
                                tcp.close();
                            } catch (IOException ignored) {
                            }
                        }

                        @Override
                        public void onError(WebSocket websocket, WebSocketException cause) {
                            try {
                                tcp.close();
                            } catch (IOException ignored) {
                            }
                        }
                    });
            wsRef[0] = ws;
            ws.connect();

            InputStream input = tcp.getInputStream();
            byte[] buffer = new byte[BUFFER_SIZE];
            int count;
            while ((count = input.read(buffer)) != -1) {
                byte[] packet = new byte[count];
                System.arraycopy(buffer, 0, packet, 0, count);
                ws.sendBinary(packet);
            }
        } catch (Exception ignored) {
            // The native connection owns retry/reconnect policy.
        } finally {
            try {
                tcp.close();
            } catch (IOException ignored) {
            }
            WebSocket ws = wsRef[0];
            if (ws != null) {
                try {
                    ws.disconnect();
                } catch (Exception ignored) {
                }
            }
        }
    }
}
