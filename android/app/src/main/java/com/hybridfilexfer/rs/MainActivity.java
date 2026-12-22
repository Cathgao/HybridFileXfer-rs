package com.hybridfilexfer.rs;

import android.app.Activity;
import android.content.ClipData;
import android.content.ClipboardManager;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.graphics.Color;
import android.graphics.Typeface;
import android.graphics.drawable.GradientDrawable;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.os.Environment;
import android.os.PowerManager;
import android.provider.Settings;
import android.util.TypedValue;
import android.view.Gravity;
import android.view.View;
import android.widget.Button;
import android.widget.EditText;
import android.widget.LinearLayout;
import android.widget.ScrollView;
import android.widget.TextView;
import android.widget.Toast;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.util.Collections;

public class MainActivity extends Activity implements HfxDaemonService.Listener {
    private static final int BG = Color.parseColor("#0B1020");
    private static final int CARD = Color.parseColor("#11182C");
    private static final int FIELD = Color.parseColor("#172039");
    private static final int BORDER = Color.parseColor("#253152");
    private static final int TEXT = Color.parseColor("#E6ECF8");
    private static final int MUTED = Color.parseColor("#8B9BB9");
    private static final int ACCENT = Color.parseColor("#38BDF8");
    private static final int PRIMARY = Color.parseColor("#0284C7");
    private static final int SUCCESS = Color.parseColor("#16A34A");
    private static final int DANGER = Color.parseColor("#DC2626");

    private static final String PREFS = "hfx_prefs";

    private TextView statusPill;
    private TextView ipText;
    private TextView permText;
    private TextView batteryText;
    private ScrollView logScroll;
    private TextView logView;
    private Button permBtn;
    private Button batteryBtn;
    private Button toggleBtn;
    private EditText portInput;
    private EditText rootInput;
    private SharedPreferences prefs;

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        prefs = getSharedPreferences(PREFS, MODE_PRIVATE);

        ScrollView pageScroll = new ScrollView(this);
        pageScroll.setFillViewport(true);
        pageScroll.setBackgroundColor(BG);

        LinearLayout root = new LinearLayout(this);
        root.setOrientation(LinearLayout.VERTICAL);
        root.setBackgroundColor(BG);
        root.setPadding(dp(14), dp(14), dp(14), dp(16));
        pageScroll.addView(root, matchWrap());

        // Header
        LinearLayout header = new LinearLayout(this);
        header.setOrientation(LinearLayout.HORIZONTAL);
        header.setGravity(Gravity.CENTER_VERTICAL);
        LinearLayout.LayoutParams hLp = new LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT, LinearLayout.LayoutParams.WRAP_CONTENT
        );
        hLp.bottomMargin = dp(10);
        root.addView(header, hLp);

        TextView title = new TextView(this);
        title.setText("HybridFileXfer-rs");
        title.setTextColor(TEXT);
        title.setTextSize(TypedValue.COMPLEX_UNIT_SP, 20);
        title.setTypeface(null, Typeface.BOLD);
        header.addView(title);

        TextView badge = new TextView(this);
        badge.setText("HFX2");
        badge.setTextColor(ACCENT);
        badge.setTextSize(TypedValue.COMPLEX_UNIT_SP, 11);
        badge.setTypeface(Typeface.MONOSPACE, Typeface.BOLD);
        badge.setPadding(dp(7), dp(2), dp(7), dp(2));
        badge.setBackground(roundRect(Color.parseColor("#132A43"), Color.parseColor("#2A5C87"), 6));
        LinearLayout.LayoutParams bLp = new LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.WRAP_CONTENT, LinearLayout.LayoutParams.WRAP_CONTENT
        );
        bLp.leftMargin = dp(8);
        header.addView(badge, bLp);

        View spacer = new View(this);
        header.addView(spacer, new LinearLayout.LayoutParams(0, 1, 1f));

        statusPill = new TextView(this);
        statusPill.setText("已停止");
        statusPill.setTextSize(TypedValue.COMPLEX_UNIT_SP, 12);
        statusPill.setPadding(dp(10), dp(4), dp(10), dp(4));
        header.addView(statusPill);

        // Connection / Control Card
        LinearLayout ctrlCard = makeCard(root);
        ipText = new TextView(this);
        ipText.setTextColor(ACCENT);
        ipText.setTypeface(Typeface.MONOSPACE);
        ipText.setTextSize(TypedValue.COMPLEX_UNIT_SP, 14);
        ipText.setOnClickListener(v -> copyIp());
        ctrlCard.addView(ipText);

        TextView hint = new TextView(this);
        hint.setText("点击上方地址即可复制 · 电脑端通过 USB 自动连接并协商 WiFi 加速");
        hint.setTextColor(MUTED);
        hint.setTextSize(TypedValue.COMPLEX_UNIT_SP, 11.5f);
        hint.setPadding(0, dp(4), 0, dp(10));
        ctrlCard.addView(hint);

        toggleBtn = new Button(this);
        toggleBtn.setAllCaps(false);
        toggleBtn.setTextColor(Color.WHITE);
        toggleBtn.setTextSize(TypedValue.COMPLEX_UNIT_SP, 15);
        toggleBtn.setTypeface(null, Typeface.BOLD);
        toggleBtn.setPadding(dp(14), dp(12), dp(14), dp(12));
        toggleBtn.setOnClickListener(v -> onToggleService());
        ctrlCard.addView(toggleBtn, matchWrap());

        // Permission Card
        LinearLayout permCard = makeCard(root);
        permText = new TextView(this);
        permText.setTextSize(TypedValue.COMPLEX_UNIT_SP, 13);
        permText.setPadding(0, 0, 0, dp(8));
        permCard.addView(permText);

        permBtn = new Button(this);
        permBtn.setAllCaps(false);
        permBtn.setText("授予所有文件访问权限");
        permBtn.setTextColor(TEXT);
        permBtn.setBackground(roundRect(FIELD, BORDER, 8));
        permBtn.setOnClickListener(v -> requestAllFilesPermission());
        permCard.addView(permBtn, matchWrapBottom(8));

        batteryText = new TextView(this);
        batteryText.setTextSize(TypedValue.COMPLEX_UNIT_SP, 13);
        batteryText.setPadding(0, dp(2), 0, dp(6));
        permCard.addView(batteryText);

        batteryBtn = new Button(this);
        batteryBtn.setAllCaps(false);
        batteryBtn.setText("允许后台运行（忽略电池优化）");
        batteryBtn.setTextColor(TEXT);
        batteryBtn.setBackground(roundRect(FIELD, BORDER, 8));
        batteryBtn.setOnClickListener(v -> requestIgnoreBatteryOptimizations());
        permCard.addView(batteryBtn, matchWrapBottom(4));

        TextView bgHint = new TextView(this);
        bgHint.setText("小米 / HyperOS 建议在应用信息中将省电策略设为「无限制」，避免切后台或锁屏后被冻结");
        bgHint.setTextColor(MUTED);
        bgHint.setTextSize(TypedValue.COMPLEX_UNIT_SP, 11);
        permCard.addView(bgHint, matchWrap());

        // Config Card
        LinearLayout cfgCard = makeCard(root);
        addSectionTitle(cfgCard, "服务与校验配置");

        addLabel(cfgCard, "监听端口");
        portInput = makeInput(String.valueOf(prefs.getInt("port", 5741)));
        portInput.setInputType(android.text.InputType.TYPE_CLASS_NUMBER);
        cfgCard.addView(portInput, matchWrapBottom(10));

        addLabel(cfgCard, "根目录");
        String defaultRoot = "/sdcard/";
        rootInput = makeInput(prefs.getString("root", defaultRoot));
        cfgCard.addView(rootInput, matchWrapBottom(6));

        LinearLayout quickRow = new LinearLayout(this);
        quickRow.setOrientation(LinearLayout.HORIZONTAL);
        LinearLayout.LayoutParams qLp = new LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT, LinearLayout.LayoutParams.WRAP_CONTENT
        );
        qLp.bottomMargin = dp(10);
        cfgCard.addView(quickRow, qLp);
        quickRow.addView(makeChip("内部存储", () -> rootInput.setText(Environment.getExternalStorageDirectory().getAbsolutePath())));
        quickRow.addView(makeChip("Download", () -> rootInput.setText(Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS).getAbsolutePath())));
        quickRow.addView(makeChip("应用目录", () -> {
            if (getExternalFilesDir(null) != null) {
                rootInput.setText(getExternalFilesDir(null).getAbsolutePath());
            }
        }));

        TextView autoHint = new TextView(this);
        autoHint.setText("通道与校验策略由电脑端通过 USB 自动协商 · 手机端固定 UFS/SSD 并行直写");
        autoHint.setTextColor(MUTED);
        autoHint.setTextSize(TypedValue.COMPLEX_UNIT_SP, 11.5f);
        cfgCard.addView(autoHint, matchWrap());

        // Logs Card (guaranteed visible height on small / high-DPI screens)
        LinearLayout logCard = new LinearLayout(this);
        logCard.setOrientation(LinearLayout.VERTICAL);
        logCard.setPadding(dp(12), dp(12), dp(12), dp(12));
        logCard.setBackground(roundRect(CARD, BORDER, 12));
        root.addView(logCard, matchWrap());

        LinearLayout logHead = new LinearLayout(this);
        logHead.setOrientation(LinearLayout.HORIZONTAL);
        logHead.setGravity(Gravity.CENTER_VERTICAL);
        logCard.addView(logHead, matchWrapBottom(6));
        TextView logTitle = new TextView(this);
        logTitle.setText("实时运行日志");
        logTitle.setTextColor(TEXT);
        logTitle.setTypeface(null, Typeface.BOLD);
        logTitle.setTextSize(TypedValue.COMPLEX_UNIT_SP, 14);
        logHead.addView(logTitle, new LinearLayout.LayoutParams(0, LinearLayout.LayoutParams.WRAP_CONTENT, 1f));
        Button copyBtn = new Button(this);
        copyBtn.setText("复制");
        copyBtn.setAllCaps(false);
        copyBtn.setTextSize(TypedValue.COMPLEX_UNIT_SP, 11.5f);
        copyBtn.setTextColor(ACCENT);
        copyBtn.setBackground(roundRect(FIELD, BORDER, 6));
        copyBtn.setPadding(dp(10), dp(4), dp(10), dp(4));
        copyBtn.setOnClickListener(v -> copyLogs());
        LinearLayout.LayoutParams copyLp = new LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.WRAP_CONTENT, LinearLayout.LayoutParams.WRAP_CONTENT
        );
        copyLp.rightMargin = dp(6);
        logHead.addView(copyBtn, copyLp);

        Button clearBtn = new Button(this);
        clearBtn.setText("清空");
        clearBtn.setAllCaps(false);
        clearBtn.setTextSize(TypedValue.COMPLEX_UNIT_SP, 11.5f);
        clearBtn.setTextColor(MUTED);
        clearBtn.setBackground(roundRect(FIELD, BORDER, 6));
        clearBtn.setPadding(dp(10), dp(4), dp(10), dp(4));
        clearBtn.setOnClickListener(v -> HfxDaemonService.clearLogs());
        logHead.addView(clearBtn);

        logScroll = new ScrollView(this) {
            @Override
            public boolean dispatchTouchEvent(android.view.MotionEvent ev) {
                int action = ev.getActionMasked();
                if (action == android.view.MotionEvent.ACTION_DOWN
                        || action == android.view.MotionEvent.ACTION_MOVE) {
                    android.view.ViewParent p = getParent();
                    if (p != null) {
                        p.requestDisallowInterceptTouchEvent(true);
                    }
                } else if (action == android.view.MotionEvent.ACTION_UP
                        || action == android.view.MotionEvent.ACTION_CANCEL) {
                    android.view.ViewParent p = getParent();
                    if (p != null) {
                        p.requestDisallowInterceptTouchEvent(false);
                    }
                }
                return super.dispatchTouchEvent(ev);
            }
        };
        logScroll.setFillViewport(false);
        logScroll.setVerticalScrollBarEnabled(true);
        logScroll.setScrollbarFadingEnabled(false);
        logScroll.setNestedScrollingEnabled(true);
        logScroll.setBackground(roundRect(Color.parseColor("#0D1426"), BORDER, 8));
        logCard.addView(logScroll, new LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT, dp(240)
        ));

        logView = new TextView(this);
        logView.setTypeface(Typeface.MONOSPACE);
        logView.setTextSize(TypedValue.COMPLEX_UNIT_SP, 11);
        logView.setTextColor(Color.parseColor("#CBD5E1"));
        logView.setPadding(dp(10), dp(8), dp(10), dp(8));
        logScroll.addView(logView, matchWrap());

        setContentView(pageScroll);
        refreshPermissionUi();
        refreshIp();
        renderState(HfxDaemonService.isRunning(), HfxDaemonService.getStatusSummary(), HfxDaemonService.getLogsText());
        handleAutoStartIntent(getIntent());
    }

    @Override
    protected void onNewIntent(Intent intent) {
        super.onNewIntent(intent);
        setIntent(intent);
        handleAutoStartIntent(intent);
    }

    private void handleAutoStartIntent(Intent intent) {
        if (intent == null || !intent.getBooleanExtra("auto_start", false)) {
            return;
        }
        int reqPort = intent.getIntExtra("port", 0);
        if (reqPort > 0 && reqPort <= 65535) {
            portInput.setText(String.valueOf(reqPort));
        }
        if (!HfxDaemonService.isRunning()) {
            onToggleService();
        }
        refreshIp();
    }

    @Override
    protected void onResume() {
        super.onResume();
        HfxDaemonService.setListener(this);
        refreshPermissionUi();
        refreshIp();
        renderState(HfxDaemonService.isRunning(), HfxDaemonService.getStatusSummary(), HfxDaemonService.getLogsText());
    }

    @Override
    protected void onPause() {
        HfxDaemonService.setListener(null);
        super.onPause();
    }

    @Override
    public void onStateChanged(boolean running, String summary, String logs) {
        runOnUiThread(() -> renderState(running, summary, logs));
    }

    private void renderState(boolean running, String summary, String logs) {
        if (running) {
            statusPill.setText("运行中");
            statusPill.setTextColor(Color.parseColor("#86EFAC"));
            statusPill.setBackground(roundRect(Color.parseColor("#0E2D1B"), Color.parseColor("#22C55E"), 99));
            toggleBtn.setText("停止 HFX2 服务");
            toggleBtn.setBackground(roundRect(DANGER, Color.parseColor("#EF4444"), 10));
        } else {
            boolean isErr = summary != null && (summary.contains("失败") || summary.contains("错误") || summary.contains("占用") || summary.contains("exit="));
            statusPill.setText(isErr ? "启动失败" : "已停止");
            statusPill.setTextColor(isErr ? Color.parseColor("#FCA5A5") : MUTED);
            statusPill.setBackground(roundRect(isErr ? Color.parseColor("#3B1219") : FIELD, isErr ? Color.parseColor("#EF4444") : BORDER, 99));
            toggleBtn.setText("启动 HFX2 服务");
            toggleBtn.setBackground(roundRect(PRIMARY, ACCENT, 10));
        }
        boolean atBottom = logScroll != null && !logScroll.canScrollVertically(1);
        logView.setText(logs == null || logs.isEmpty() ? summary + "\n等待启动..." : logs);
        if (atBottom && logScroll != null) {
            logScroll.post(() -> logScroll.fullScroll(View.FOCUS_DOWN));
        }
    }

    private void copyLogs() {
        CharSequence text = logView != null ? logView.getText() : "";
        ClipboardManager cm = (ClipboardManager) getSystemService(Context.CLIPBOARD_SERVICE);
        if (cm != null && text.length() > 0) {
            cm.setPrimaryClip(ClipData.newPlainText("hfx_logs", text));
            Toast.makeText(this, "已复制日志", Toast.LENGTH_SHORT).show();
        }
    }

    private void onToggleService() {
        if (HfxDaemonService.isRunning()) {
            Intent stop = new Intent(this, HfxDaemonService.class);
            stop.setAction(HfxDaemonService.ACTION_STOP);
            startService(stop);
            return;
        }
        int port = 5741;
        try {
            port = Integer.parseInt(portInput.getText().toString().trim());
            if (port <= 0 || port > 65535) port = 5741;
        } catch (NumberFormatException ignored) {
        }
        String root = rootInput.getText().toString().trim();
        String storage = "ssd";
        String checksum = "none";

        prefs.edit()
                .putInt("port", port)
                .putString("root", root)
                .apply();

        Intent start = new Intent(this, HfxDaemonService.class);
        start.setAction(HfxDaemonService.ACTION_START);
        start.putExtra(HfxDaemonService.EXTRA_PORT, port);
        start.putExtra(HfxDaemonService.EXTRA_ROOT, root);
        start.putExtra(HfxDaemonService.EXTRA_STORAGE, storage);
        start.putExtra(HfxDaemonService.EXTRA_CHECKSUM, checksum);

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            startForegroundService(start);
        } else {
            startService(start);
        }
        refreshIp();
    }

    private void refreshPermissionUi() {
        boolean granted = Build.VERSION.SDK_INT < Build.VERSION_CODES.R || Environment.isExternalStorageManager();
        if (granted) {
            permText.setText("存储权限：已获得所有文件访问权限 ✓");
            permText.setTextColor(Color.parseColor("#86EFAC"));
            permBtn.setVisibility(View.GONE);
        } else {
            permText.setText("存储权限：未授予（读写 /sdcard 需要开启所有文件访问）");
            permText.setTextColor(Color.parseColor("#FCD34D"));
            permBtn.setVisibility(View.VISIBLE);
        }

        PowerManager pm = (PowerManager) getSystemService(Context.POWER_SERVICE);
        boolean ignoring = pm == null || pm.isIgnoringBatteryOptimizations(getPackageName());
        if (ignoring) {
            batteryText.setText("后台保活：已忽略电池优化 ✓");
            batteryText.setTextColor(Color.parseColor("#86EFAC"));
            batteryBtn.setVisibility(View.GONE);
        } else {
            batteryText.setText("后台保活：未忽略电池优化（后台/锁屏可能断开）");
            batteryText.setTextColor(Color.parseColor("#FCD34D"));
            batteryBtn.setVisibility(View.VISIBLE);
        }
    }

    private void requestIgnoreBatteryOptimizations() {
        try {
            Intent i = new Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS);
            i.setData(Uri.parse("package:" + getPackageName()));
            startActivity(i);
        } catch (Exception e) {
            try {
                startActivity(new Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS));
            } catch (Exception ignored) {
                Toast.makeText(this, "请在系统设置中手动关闭电池优化", Toast.LENGTH_SHORT).show();
            }
        }
    }

    private void requestAllFilesPermission() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            try {
                Intent i = new Intent(Settings.ACTION_MANAGE_APP_ALL_FILES_ACCESS_PERMISSION);
                i.setData(Uri.parse("package:" + getPackageName()));
                startActivity(i);
            } catch (Exception e) {
                startActivity(new Intent(Settings.ACTION_MANAGE_ALL_FILES_ACCESS_PERMISSION));
            }
        }
    }

    private void refreshIp() {
        String ip = findLocalIpv4();
        int port = 5741;
        try {
            port = Integer.parseInt(portInput.getText().toString().trim());
        } catch (Exception ignored) {
        }
        ipText.setText((ip != null ? ip : "127.0.0.1") + ":" + port);
    }

    private void copyIp() {
        ClipboardManager cm = (ClipboardManager) getSystemService(Context.CLIPBOARD_SERVICE);
        if (cm != null) {
            cm.setPrimaryClip(ClipData.newPlainText("hfx_addr", ipText.getText()));
            Toast.makeText(this, "已复制: " + ipText.getText(), Toast.LENGTH_SHORT).show();
        }
    }

    private String findLocalIpv4() {
        try {
            String fallback = null;
            for (NetworkInterface nif : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                if (!nif.isUp() || nif.isLoopback()) continue;
                for (InetAddress addr : Collections.list(nif.getInetAddresses())) {
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        String host = addr.getHostAddress();
                        if (nif.getName().startsWith("wlan") || nif.getName().startsWith("eth")) {
                            return host;
                        }
                        if (fallback == null) fallback = host;
                    }
                }
            }
            return fallback;
        } catch (Exception e) {
            return null;
        }
    }

    private LinearLayout makeCard(LinearLayout parent) {
        LinearLayout card = new LinearLayout(this);
        card.setOrientation(LinearLayout.VERTICAL);
        card.setPadding(dp(12), dp(12), dp(12), dp(12));
        card.setBackground(roundRect(CARD, BORDER, 12));
        LinearLayout.LayoutParams lp = new LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT, LinearLayout.LayoutParams.WRAP_CONTENT
        );
        lp.bottomMargin = dp(10);
        parent.addView(card, lp);
        return card;
    }

    private void addSectionTitle(LinearLayout parent, String text) {
        TextView tv = new TextView(this);
        tv.setText(text);
        tv.setTextColor(TEXT);
        tv.setTextSize(TypedValue.COMPLEX_UNIT_SP, 14);
        tv.setTypeface(null, Typeface.BOLD);
        parent.addView(tv, matchWrapBottom(10));
    }

    private void addLabel(LinearLayout parent, String text) {
        TextView tv = new TextView(this);
        tv.setText(text);
        tv.setTextColor(MUTED);
        tv.setTextSize(TypedValue.COMPLEX_UNIT_SP, 12);
        parent.addView(tv, matchWrapBottom(4));
    }

    private EditText makeInput(String value) {
        EditText et = new EditText(this);
        et.setText(value);
        et.setTextColor(TEXT);
        et.setHintTextColor(MUTED);
        et.setTypeface(Typeface.MONOSPACE);
        et.setTextSize(TypedValue.COMPLEX_UNIT_SP, 13);
        et.setSingleLine(true);
        et.setPadding(dp(10), dp(8), dp(10), dp(8));
        et.setBackground(roundRect(FIELD, BORDER, 8));
        return et;
    }

    private Button makeChip(String label, Runnable action) {
        Button b = new Button(this);
        b.setText(label);
        b.setAllCaps(false);
        b.setTextColor(ACCENT);
        b.setTextSize(TypedValue.COMPLEX_UNIT_SP, 11.5f);
        b.setBackground(roundRect(Color.parseColor("#132A43"), Color.parseColor("#2A5C87"), 6));
        b.setPadding(dp(10), dp(4), dp(10), dp(4));
        b.setOnClickListener(v -> action.run());
        LinearLayout.LayoutParams lp = new LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.WRAP_CONTENT, LinearLayout.LayoutParams.WRAP_CONTENT
        );
        lp.rightMargin = dp(8);
        b.setLayoutParams(lp);
        return b;
    }

    private GradientDrawable roundRect(int fill, int stroke, int radiusDp) {
        GradientDrawable gd = new GradientDrawable();
        gd.setColor(fill);
        gd.setStroke(dp(1), stroke);
        gd.setCornerRadius(dp(radiusDp));
        return gd;
    }

    private LinearLayout.LayoutParams matchWrap() {
        return new LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT, LinearLayout.LayoutParams.WRAP_CONTENT
        );
    }

    private LinearLayout.LayoutParams matchWrapBottom(int bottomDp) {
        LinearLayout.LayoutParams lp = matchWrap();
        lp.bottomMargin = dp(bottomDp);
        return lp;
    }

    private int dp(int v) {
        return Math.round(TypedValue.applyDimension(
                TypedValue.COMPLEX_UNIT_DIP, v, getResources().getDisplayMetrics()
        ));
    }
}
