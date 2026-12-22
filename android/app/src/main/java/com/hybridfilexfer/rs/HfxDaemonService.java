package com.hybridfilexfer.rs;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.net.wifi.WifiManager;
import android.os.Build;
import android.os.IBinder;
import android.os.PowerManager;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

public class HfxDaemonService extends Service {
    public static final String ACTION_START = "com.hybridfilexfer.rs.START";
    public static final String ACTION_STOP = "com.hybridfilexfer.rs.STOP";
    public static final String EXTRA_PORT = "port";
    public static final String EXTRA_ROOT = "root";
    public static final String EXTRA_STORAGE = "storage";
    public static final String EXTRA_CHECKSUM = "checksum";

    private static final String CHANNEL_ID = "hfx_daemon_channel";
    private static final int NOTIF_ID = 5741;
    private static final int MAX_LOG_LINES = 400;

    public interface Listener {
        void onStateChanged(boolean running, String summary, String logs);
    }

    private static volatile boolean running = false;
    private static volatile String statusSummary = "已停止";
    private static final ArrayDeque<String> logLines = new ArrayDeque<>();
    private static volatile Listener listener;
    private static Process daemonProc;
    private PowerManager.WakeLock wakeLock;
    private WifiManager.WifiLock wifiLock;

    public static boolean isRunning() {
        return running;
    }

    public static String getStatusSummary() {
        return statusSummary;
    }

    public static synchronized String getLogsText() {
        StringBuilder sb = new StringBuilder();
        for (String line : logLines) {
            sb.append(line).append('\n');
        }
        return sb.toString();
    }

    public static synchronized void clearLogs() {
        logLines.clear();
        notifyListener();
    }

    public static void setListener(Listener l) {
        listener = l;
    }

    private static synchronized void appendLog(String line) {
        logLines.addLast(line);
        while (logLines.size() > MAX_LOG_LINES) {
            logLines.removeFirst();
        }
        notifyListener();
    }

    private static void notifyListener() {
        Listener l = listener;
        if (l != null) {
            l.onStateChanged(running, statusSummary, getLogsText());
        }
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }

    @Override
    public void onCreate() {
        super.onCreate();
        createChannel();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        String action = intent != null ? intent.getAction() : ACTION_START;
        if (ACTION_STOP.equals(action)) {
            stopDaemon();
            stopForeground(true);
            stopSelf();
            return START_NOT_STICKY;
        }

        int port = intent != null ? intent.getIntExtra(EXTRA_PORT, 5741) : 5741;
        String root = intent != null ? intent.getStringExtra(EXTRA_ROOT) : null;
        String storage = intent != null ? intent.getStringExtra(EXTRA_STORAGE) : "ssd";
        String checksum = intent != null ? intent.getStringExtra(EXTRA_CHECKSUM) : "none";

        if (root == null || root.trim().isEmpty()) {
            File ext = getExternalFilesDir(null);
            root = ext != null ? ext.getAbsolutePath() : getFilesDir().getAbsolutePath();
        }

        startForeground(NOTIF_ID, buildNotification("正在启动 HFX2 服务 (端口 " + port + ")..."));
        startDaemon(port, root.trim(), storage, checksum);
        return START_REDELIVER_INTENT;
    }

    private void acquireLocks() {
        try {
            if (wakeLock == null) {
                PowerManager pm = (PowerManager) getSystemService(Context.POWER_SERVICE);
                if (pm != null) {
                    wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "HybridFileXfer:DaemonWakeLock");
                    wakeLock.setReferenceCounted(false);
                }
            }
            if (wakeLock != null && !wakeLock.isHeld()) {
                wakeLock.acquire();
            }
        } catch (Exception e) {
            appendLog("[WARN] WakeLock acquire failed: " + e.getMessage());
        }
        try {
            if (wifiLock == null) {
                WifiManager wm = (WifiManager) getApplicationContext().getSystemService(Context.WIFI_SERVICE);
                if (wm != null) {
                    int mode = Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q
                            ? WifiManager.WIFI_MODE_FULL_LOW_LATENCY
                            : WifiManager.WIFI_MODE_FULL_HIGH_PERF;
                    wifiLock = wm.createWifiLock(mode, "HybridFileXfer:DaemonWifiLock");
                    wifiLock.setReferenceCounted(false);
                }
            }
            if (wifiLock != null && !wifiLock.isHeld()) {
                wifiLock.acquire();
            }
        } catch (Exception e) {
            appendLog("[WARN] WifiLock acquire failed: " + e.getMessage());
        }
    }

    private void releaseLocks() {
        try {
            if (wakeLock != null && wakeLock.isHeld()) {
                wakeLock.release();
            }
        } catch (Exception ignored) {
        }
        try {
            if (wifiLock != null && wifiLock.isHeld()) {
                wifiLock.release();
            }
        } catch (Exception ignored) {
        }
    }

    private synchronized void startDaemon(int port, String root, String storage, String checksum) {
        stopDaemon();

        String binPath = getApplicationInfo().nativeLibraryDir + "/libhfx_daemon.so";
        File bin = new File(binPath);
        if (!bin.exists()) {
            running = false;
            statusSummary = "错误: 未找到 libhfx_daemon.so";
            appendLog("[ERR] Missing native binary: " + binPath);
            updateNotification(statusSummary);
            notifyListener();
            return;
        }
        bin.setExecutable(true, true);

        List<String> cmd = new ArrayList<>();
        cmd.add(binPath);
        cmd.add("--listen");
        cmd.add("0.0.0.0:" + port);
        cmd.add("--root");
        cmd.add(root);
        cmd.add("--storage");
        cmd.add("hdd".equals(storage) ? "hdd" : "ssd");
        cmd.add("--checksum");
        cmd.add("fast32".equals(checksum) ? "fast32" : "none");

        try {
            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.redirectErrorStream(true);
            final Process proc = pb.start();
            daemonProc = proc;
            running = true;
            acquireLocks();
            PowerManager pm = (PowerManager) getSystemService(Context.POWER_SERVICE);
            if (pm != null && !pm.isIgnoringBatteryOptimizations(getPackageName())) {
                appendLog("[WARN] 未忽略电池优化，锁屏/后台可能被系统冻结");
            }
            statusSummary = "监听 0.0.0.0:" + port + " · " + checksum;
            appendLog("[OK] started: port=" + port + " root=" + root + " storage=" + storage + " checksum=" + checksum);
            updateNotification("HFX2 运行中 · 端口 " + port);
            notifyListener();

            new Thread(() -> {
                String lastErr = null;
                try (BufferedReader br = new BufferedReader(new InputStreamReader(proc.getInputStream()))) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        appendLog(line);
                        if (line.contains("Address already in use") || line.contains("failed to bind")) {
                            lastErr = "端口 " + port + " 已被其他进程占用 (请更换端口或停止旧 daemon)";
                        }
                    }
                } catch (Exception e) {
                    appendLog("[IO] " + e.getMessage());
                }
                int code = -1;
                try {
                    code = proc.waitFor();
                } catch (InterruptedException ignored) {
                }
                synchronized (HfxDaemonService.class) {
                    if (daemonProc == proc) {
                        daemonProc = null;
                        running = false;
                        releaseLocks();
                        statusSummary = lastErr != null ? lastErr : "已停止 (exit=" + code + ")";
                        appendLog("[EXIT] " + statusSummary + " code=" + code);
                        updateNotification(statusSummary);
                        notifyListener();
                    }
                }
            }, "hfx-daemon-log").start();
        } catch (Exception e) {
            running = false;
            statusSummary = "启动失败: " + e.getMessage();
            appendLog("[ERR] " + e.getMessage());
            updateNotification(statusSummary);
            notifyListener();
        }
    }

    private synchronized void stopDaemon() {
        Process p = daemonProc;
        daemonProc = null;
        if (p != null) {
            p.destroy();
            appendLog("[INFO] stopping daemon...");
        }
        running = false;
        releaseLocks();
        statusSummary = "已停止";
        notifyListener();
    }

    @Override
    public void onDestroy() {
        stopDaemon();
        super.onDestroy();
    }

    private void createChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            NotificationChannel ch = new NotificationChannel(
                    CHANNEL_ID,
                    "HybridFileXfer-rs 服务",
                    NotificationManager.IMPORTANCE_LOW
            );
            NotificationManager nm = (NotificationManager) getSystemService(NOTIFICATION_SERVICE);
            if (nm != null) {
                nm.createNotificationChannel(ch);
            }
        }
    }

    private void updateNotification(String text) {
        NotificationManager nm = (NotificationManager) getSystemService(NOTIFICATION_SERVICE);
        if (nm != null) {
            nm.notify(NOTIF_ID, buildNotification(text));
        }
    }

    private Notification buildNotification(String text) {
        Intent openIntent = new Intent(this, MainActivity.class);
        PendingIntent openPi = PendingIntent.getActivity(
                this, 0, openIntent, PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT
        );
        Intent stopIntent = new Intent(this, HfxDaemonService.class);
        stopIntent.setAction(ACTION_STOP);
        PendingIntent stopPi = PendingIntent.getService(
                this, 1, stopIntent, PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT
        );
        Notification.Builder b = Build.VERSION.SDK_INT >= Build.VERSION_CODES.O
                ? new Notification.Builder(this, CHANNEL_ID)
                : new Notification.Builder(this);
        b.setContentTitle("HybridFileXfer-rs (HFX2)")
                .setContentText(text)
                .setSmallIcon(android.R.drawable.stat_sys_upload_done)
                .setContentIntent(openPi)
                .setOngoing(running)
                .addAction(android.R.drawable.ic_menu_close_clear_cancel, "停止", stopPi);
        return b.build();
    }
}
