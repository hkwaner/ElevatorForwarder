package org.example.demo2.elevator;

import org.example.demo2.Config;
import org.example.demo2.LogicHandler;
import org.example.demo2.alarm.ElevatorAlarmReporter;
import org.example.demo2.alarm.ElevatorAlarmType;
import org.example.demo2.mqtt.MqttManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * 处理接收到的电梯消息,处理后通过 mqtt 广播出去。
 * <p>
 * 事件驱动 + 单槽最新值:电梯侧每收到一帧调用 {@link #submit(ElevatorResult)} 放入容量1的槽,
 * 本线程从槽取最新帧,按 1 秒墙钟冷却后广播。槽只保留最新一帧(新覆盖旧),不会积压陈旧消息。
 * <p>
 * 支持看门狗重启:内部工作线程,提供心跳和重启方法。
 */
public class ElevatorResultHandler {
    private static final Logger log = LoggerFactory.getLogger(ElevatorResultHandler.class);
    private volatile boolean runFlag = true;
    private final MqttManager mqttManager = MqttManager.getInstance();

    /** 单槽:容量1,只保留最新一帧,新帧覆盖旧帧,防止积压 */
    private final BlockingQueue<ElevatorResult> slot = new ArrayBlockingQueue<>(1);
    /** 最新已接收帧(不论是否已广播),供占用确认等读取最新状态 */
    private volatile ElevatorResult latestReceived;
    /** 上次广播墙钟时间(ms),用于 1 秒冷却 */
    private volatile long lastBroadcastMs = 0;
    /** 广播最小间隔(毫秒) */
    private static final long BROADCAST_INTERVAL_MS = 900L;

    /** 看门狗心跳:每次循环更新 */
    private volatile long lastLoopTimeMs = System.currentTimeMillis();
    /** 内部工作线程 */
    private Thread worker;

    // ==================== 卡住检测与跨楼层重试 ====================
    /** 卡住判定阈值:楼层未变化持续超过此时间(毫秒)视为卡住 */
    private static final long STUCK_THRESHOLD_MS = 120_000L;
    /** 重试超时:每个重试阶段的最大等待时间(毫秒) */
    private static final long RETRY_TIMEOUT_MS = 120_000L;
    /** 最大跨楼层重试次数(超过后直接发目标楼层或放弃) */
    private static final int MAX_RETRY_ATTEMPTS = 3;
    /** 上次原始楼层,用于检测楼层变化 */
    private volatile int lastRawFloor = -1;
    /** 上次楼层变化时间(ms) */
    private volatile long lastFloorChangeMs = System.currentTimeMillis();
    /** 上一帧是否运动中,用于电梯从静止启动时重置卡住计时 */
    private volatile boolean lastMoving = false;
    /** 重试状态 */
    private enum RetryState { NORMAL, RETRY_MOVING, RETRY_TO_APPROACH, RETRY_RETURNING }
    private volatile RetryState retryState = RetryState.NORMAL;
    /** 重试中转楼层 */
    private volatile int retryFloorValue = 0;
    /** 重试的原始目标楼层 */
    private volatile int retryTargetFloor = 0;
    /** 当前重试阶段开始时间(ms) */
    private volatile long retryStartTime = 0;
    /** 当前重试次数(初始重试为1,每次失败递增) */
    private volatile int retryAttemptCount = 0;
    /** 上次尝试过的中转楼层(重试时排除,避免重复选同一层) */
    private volatile int lastTriedRetryFloor = 0;
    /** 重试返回目标前是否先回方向校准起点层 */
    private volatile boolean retryViaApproach = false;
    /** 重试返回目标前要经过的起点层(0=不经过) */
    private volatile int retryApproachFloor = 0;
    /** 已上报卡住报警,等待最终到达目标层后上报恢复报警 */
    private volatile boolean stuckAlarmPending = false;

    // ==================== 方向校准(固定起点层) ====================
    /** 方向校准任务阶段 */
    private enum RoutePhase { NONE, TO_APPROACH, TO_TARGET }
    /** 方向校准/重试状态锁:MQTT线程发起选层与电梯帧处理线程共用 */
    private final Object routeLock = new Object();
    /** 当前方向校准任务阶段 */
    private volatile RoutePhase routePhase = RoutePhase.NONE;
    /** 方向校准任务的最终目标楼层(0=无任务) */
    private volatile int routeTargetFloor = 0;
    /** 方向校准任务的起点楼层(先去这里,再去目标层) */
    private volatile int routeApproachFloor = 0;
    /** 方向校准阶段无动作超时:电梯一直不动时,多久重发当前段指令(毫秒) */
    private static final long ROUTE_NO_MOVE_TIMEOUT_MS = 10_000L;
    /** 方向校准阶段无动作时最多重发当前段指令次数 */
    private static final int ROUTE_MAX_RESEND = 3;
    /** 当前方向校准段的计时起点(ms):电梯持续无动作超过阈值则重发 */
    private volatile long routeStageStartMs = 0;
    /** 当前方向校准段已重发次数 */
    private volatile int routeResendCount = 0;
    /** 方向校准任务启动时间(纳秒),用于丢弃任务启动前收到的旧帧 */
    private volatile long routeStartTimeNano = 0;
    /** 重复选层日志上次打印时间(ms),相同内容限流10秒 */
    private long lastRepeatSelectLogMs = 0;

    private ElevatorResultHandler() {
    }

    private static final class InstanceHolder {
        private static final ElevatorResultHandler INSTANCE = new ElevatorResultHandler();
    }

    public static ElevatorResultHandler getInstance() {
        return InstanceHolder.INSTANCE;
    }

    /**
     * 电梯侧每收到一帧调用:放入单槽,由广播线程取最新帧发送。
     * worker 正在忙时,新帧会覆盖槽中尚未消费的旧帧,不会积压。
     */
    public void submit(ElevatorResult result) {
        if (result == null) return;
        latestReceived = result;
        if (!slot.offer(result)) {
            slot.clear();
            slot.offer(result);
        }
    }

    private boolean lastIsDataReceiveTimeout = false;
    public volatile static int dataReceiveTimeoutNum;

    /**
     * 启动内部工作线程
     */
    public synchronized void start() {
        if (worker != null && worker.isAlive()) return;
        runFlag = true;
        worker = new Thread(this::runLoop, "ElevatorResultHandler");
        worker.setDaemon(true);
        worker.start();
    }

    private void runLoop() {
        ElevatorConnector connector = ElevatorConnector.getInstance();
        ElevatorResult pending = null; // 冷却期间暂存帧,不丢弃
        while (runFlag) {
            lastLoopTimeMs = System.currentTimeMillis();

            // 检测数据接收超时:长时间没收到电梯数据,主动关闭连接触发重连
            if (connector.isDataReceiveTimeout()) {
                if (!lastIsDataReceiveTimeout) log.info("接收数据超时 次数:{}", dataReceiveTimeoutNum += 1);
                lastIsDataReceiveTimeout = true;
            } else {
                lastIsDataReceiveTimeout = false;
            }

            // 用冷却剩余时间作为poll超时:冷却中等到边界,冷却后用200ms做超时检测
            long remaining = BROADCAST_INTERVAL_MS - (System.currentTimeMillis() - lastBroadcastMs);
            long pollTimeout = remaining > 0 ? remaining : 200L;

            // 阻塞等待新帧;有新帧就更新pending为最新
            try {
                ElevatorResult newer = slot.poll(pollTimeout, TimeUnit.MILLISECONDS);
                if (newer != null) {
                    pending = newer;
                    handleStuckDetection(newer);
                }
            } catch (InterruptedException e) {
                continue;
            }

            // 冷却未过:保留pending,继续等
            if (System.currentTimeMillis() - lastBroadcastMs < BROADCAST_INTERVAL_MS) {
                continue;
            }

            // 冷却已过:广播pending(如果有)
            if (pending == null) continue;
            ElevatorResult result = pending;
            pending = null;

            // 重试/方向校准期间:字段仍伪装成运动中,status 文案说明实际在做什么;
            // 到达目标层时状态已在本帧处理中清零,不会覆盖,机器人能正常看到到达
            String maskStatus = buildMaskStatus(result);
            if (maskStatus != null) {
                result = result.asMovingOverride(maskStatus);
            }

            lastBroadcastMs = System.currentTimeMillis();
            mqttManager.broadcastElevatorResult(result);
        }
    }

    /**
     * 重试/方向校准期间的状态文案:只影响人看到的 status,isMoving/isLeveling 仍按原逻辑伪装。
     * 返回 null 表示当前没有重试/方向校准任务,不需要覆盖。
     */
    private String buildMaskStatus(ElevatorResult result) {
        synchronized (routeLock) {
            boolean retrying = retryState != RetryState.NORMAL;
            if (!retrying && routePhase == RoutePhase.NONE) return null;

            String prefix;
            String action;
            int legFloor;
            if (retrying) {
                prefix = "重试:";
                switch (retryState) {
                    case RETRY_MOVING:
                        action = "去中转";
                        legFloor = retryFloorValue;
                        break;
                    case RETRY_TO_APPROACH:
                        action = "回起点";
                        legFloor = retryApproachFloor;
                        break;
                    case RETRY_RETURNING:
                        action = "回目标";
                        legFloor = retryTargetFloor;
                        break;
                    default:
                        action = "去目标";
                        legFloor = routeTargetFloor;
                        break;
                }
            } else {
                prefix = "校准:";
                if (routePhase == RoutePhase.TO_APPROACH) {
                    action = "去起点";
                    legFloor = routeApproachFloor;
                } else {
                    action = "去目标";
                    legFloor = routeTargetFloor;
                }
            }

            if (legFloor <= 0) {
                return prefix + (result.isMoving() ? "运动中" : "等待");
            }

            String leg = action + legFloor + "层";
            if (result.isMovingUp()) return prefix + "上行" + leg;
            if (result.isMovingDown()) return prefix + "下行" + leg;
            if (result.isMoving()) return prefix + "正在" + leg;

            int floor = result.getRawFloor();
            if (floor > 0) {
                if (floor == legFloor) return prefix + floor + "层等待平层";
                return prefix + floor + "层等待" + leg;
            }
            return prefix + "等待" + leg;
        }
    }

    // ==================== 卡住检测与跨楼层重试 ====================

    /**
     * 检测电梯卡住并自动跨楼层重试。
     * 电梯运动中且不在平层时,如果楼层长时间未变化,发送跨楼层指令打破卡死,
     * 到达中转楼层后再重新发送原始目标楼层。
     * <p>
     * 同时驱动方向校准任务:到达起点层后发目标层,到达目标层后结束任务。
     */
    private void handleStuckDetection(ElevatorResult result) {
        // 就地模式:程序不可用,不主动干预电梯,禁止卡住自动重试/方向校准(避免干扰现场人工操作)
        if (LogicHandler.getInstance().isLocal()) {
            synchronized (routeLock) {
                if (retryState != RetryState.NORMAL || routePhase != RoutePhase.NONE) {
                    log.info("[方向校准] 就地模式,终止任务(目标{}层,阶段{})", routeTargetFloor, routePhase);
                    resetRetryStateLocked();
                    resetRouteLocked();
                    stuckAlarmPending = false;
                }
            }
            return;
        }

        synchronized (routeLock) {
            int rawFloor = result.getRawFloor();
            int target = ElevatorConnector.getInstance().getTargetFloor();

            // 跟踪楼层变化
            if (rawFloor != lastRawFloor) {
                lastRawFloor = rawFloor;
                lastFloorChangeMs = System.currentTimeMillis();
            }

            // 电梯从静止转为运动时,重置卡住计时
            // (避免电梯长时间停在某层后启动时,因 lastFloorChangeMs 过期而误判卡住)
            if (!lastMoving && result.isMoving()) {
                lastFloorChangeMs = System.currentTimeMillis();
            }
            lastMoving = result.isMoving();

            // 重试流程中:交给重试状态机处理
            if (retryState != RetryState.NORMAL) {
                handleRetry(result, target);
                if (retryState != RetryState.NORMAL) {
                    return;
                }
                // 重试在本帧结束:继续处理方向校准任务(可能马上要发目标层)
                target = ElevatorConnector.getInstance().getTargetFloor();
            }

            // 方向校准:先处理起点层到达/目标层到达
            if (routePhase != RoutePhase.NONE) {
                handleRouteFrameLocked(result);
                if (routePhase == RoutePhase.NONE) {
                    return;
                }
                // 起点层到达时目标段可能已切换,重新取当前段目标
                target = ElevatorConnector.getInstance().getTargetFloor();
            } else if (target > 0 && result.isLeveling() && result.getFloor() == target) {
                // 无方向校准任务时的旧逻辑:目标到达清零
                ElevatorConnector.getInstance().clearTargetFloor();
                return;
            }

            // 只在运动中 + 不在平层 + 有目标楼层时检测
            if (target <= 0 || !result.isMoving() || result.isLeveling()) {
                return;
            }

            // 检测卡住:楼层长时间未变
            long stuckDuration = System.currentTimeMillis() - lastFloorChangeMs;
            if (stuckDuration > STUCK_THRESHOLD_MS) {
                int retryFloor = pickRetryFloor(rawFloor, target);
                log.warn("[电梯卡住检测] 楼层{}已{}秒未变化,运动中未平层,跨楼层重试:卡住楼层{}→中转{}→目标{}",
                        rawFloor, stuckDuration / 1000, rawFloor, retryFloor, target);
                retryTargetFloor = target;
                retryFloorValue = retryFloor;
                // 卡在前往目标层的最后一段时,重试返回也要先经过方向校准起点层
                retryViaApproach = routePhase == RoutePhase.TO_TARGET
                        && routeTargetFloor == target && routeApproachFloor > 0;
                retryApproachFloor = retryViaApproach ? routeApproachFloor : 0;
                retryStartTime = System.currentTimeMillis();
                lastFloorChangeMs = System.currentTimeMillis();
                retryAttemptCount = 1;
                lastTriedRetryFloor = 0;
                retryState = RetryState.RETRY_MOVING;
                ElevatorConnector.getInstance().setSelectFloorForRetry(retryFloor);
                // 电梯卡住报警(自动重试前,HTTP上报平台):完整自定义内容
                int finalTarget = routePhase != RoutePhase.NONE ? routeTargetFloor : target;
                String alarmContent = finalTarget != target
                        ? "检测到电梯卡在" + rawFloor + "层,目标" + finalTarget + "层(当前前往" + target + "层),正在自动处理"
                        : "检测到电梯卡在" + rawFloor + "层,目标" + target + "层,正在自动处理";
                stuckAlarmPending = true;
                ElevatorAlarmReporter.report(ElevatorAlarmType.STUCK, alarmContent);
            }
        }
    }

    /**
     * 重试状态机:处理中转楼层到达、起点层返回、目标楼层返回、以及重试过程中的再次卡住。
     * <p>
     * 重试期间广播保持电梯原始状态(运动中),不注入异常状态:
     * 机器人端收到异常状态会触发软件急停,运动状态下只是继续等待到达。
     */
    private void handleRetry(ElevatorResult result, int target) {
        // 目标段被外部改变(正常由 onExternalSelectFloor 同步处理,这里兜底):放弃重试与方向校准
        if ((retryState == RetryState.RETRY_MOVING && target != retryFloorValue)
                || (retryState == RetryState.RETRY_TO_APPROACH && target != retryApproachFloor)
                || (retryState == RetryState.RETRY_RETURNING && target != retryTargetFloor)) {
            log.info("[方向校准] 检测到目标变化(target={}),终止重试", target);
            resetRetryStateLocked();
            resetRouteLocked();
            stuckAlarmPending = false;
            return;
        }

        long now = System.currentTimeMillis();
        int rawFloor = result.getRawFloor();
        boolean stuckAgain = (now - lastFloorChangeMs) > STUCK_THRESHOLD_MS;
        boolean timeout = (now - retryStartTime) > RETRY_TIMEOUT_MS;

        switch (retryState) {
            case RETRY_MOVING:
                if (result.isLeveling() && result.getFloor() == retryFloorValue) {
                    onRetryDetourArrivedLocked();
                } else if (stuckAgain || timeout) {
                    onRetryFailedLocked(rawFloor, true);
                }
                break;

            case RETRY_TO_APPROACH:
                if (result.isLeveling() && result.getFloor() == retryApproachFloor) {
                    log.info("[电梯卡住恢复] 到达起点层{},重新发送目标楼层{}", retryApproachFloor, retryTargetFloor);
                    retryStartTime = now;
                    lastFloorChangeMs = now;
                    retryState = RetryState.RETRY_RETURNING;
                    ElevatorConnector.getInstance().setSelectFloorForRetry(retryTargetFloor);
                } else if (stuckAgain || timeout) {
                    onRetryFailedLocked(rawFloor, true);
                }
                break;

            case RETRY_RETURNING:
                if (result.isLeveling() && result.getFloor() == retryTargetFloor) {
                    onRetrySucceededLocked();
                } else if (stuckAgain || timeout) {
                    onRetryFailedLocked(rawFloor, false);
                }
                break;

            default:
                break;
        }
    }

    /**
     * 重试中转楼层到达:最后一段要回到目标层的,先回方向校准起点层,再发目标层。
     * 调用方必须持有 routeLock。
     */
    private void onRetryDetourArrivedLocked() {
        long now = System.currentTimeMillis();
        retryStartTime = now;
        lastFloorChangeMs = now;
        if (retryViaApproach && retryFloorValue != retryApproachFloor) {
            log.info("[电梯卡住恢复] 到达中转楼层{},先返回起点层{},再发送目标楼层{}",
                    retryFloorValue, retryApproachFloor, retryTargetFloor);
            retryState = RetryState.RETRY_TO_APPROACH;
            ElevatorConnector.getInstance().setSelectFloorForRetry(retryApproachFloor);
        } else {
            log.info("[电梯卡住恢复] 到达中转楼层{},重新发送目标楼层{}", retryFloorValue, retryTargetFloor);
            retryState = RetryState.RETRY_RETURNING;
            ElevatorConnector.getInstance().setSelectFloorForRetry(retryTargetFloor);
        }
    }

    /**
     * 重试成功到达目标楼层。调用方必须持有 routeLock。
     */
    private void onRetrySucceededLocked() {
        log.info("[电梯卡住恢复] 到达重试目标楼层{},重试成功", retryTargetFloor);
        int reachedFloor = retryTargetFloor;
        boolean isFinalTarget = routePhase == RoutePhase.NONE || routeTargetFloor == reachedFloor;
        ElevatorConnector.getInstance().clearTargetFloor();
        resetRetryStateLocked();
        // 方向校准任务如果还在,目标已到达,直接完成任务,避免下一帧再次发指令
        if (routePhase != RoutePhase.NONE && routeTargetFloor == reachedFloor) {
            log.info("[方向校准] 重试后到达目标层{}层,任务完成", reachedFloor);
            resetRouteLocked();
        }
        // 只有最终目标到达才上报恢复报警;若只是恢复到起点层,等真正到达目标层再报
        if (isFinalTarget) {
            reportRecoveredIfPendingLocked(reachedFloor);
        }
    }

    /** 已上报过卡住报警时,最终到达目标层后上报恢复报警。调用方必须持有 routeLock。 */
    private void reportRecoveredIfPendingLocked(int reachedFloor) {
        if (!stuckAlarmPending) return;
        stuckAlarmPending = false;
        // 电梯卡住恢复报警(重试成功,HTTP上报平台):完整自定义内容
        ElevatorAlarmReporter.report(ElevatorAlarmType.RECOVERED,
                "检测到电梯已恢复,到达目标" + reachedFloor + "层");
    }

    /**
     * 重试阶段卡住/超时处理:尝试新的中转楼层;超过最大次数后做最后一次尝试或放弃。
     * 调用方必须持有 routeLock。
     *
     * @param canFinalAttempt true=超过次数后直接发目标楼层做最后尝试; false=直接放弃
     */
    private void onRetryFailedLocked(int rawFloor, boolean canFinalAttempt) {
        retryAttemptCount++;
        long now = System.currentTimeMillis();
        if (retryAttemptCount > MAX_RETRY_ATTEMPTS) {
            if (canFinalAttempt) {
                // 超过最大重试次数:直接发送目标楼层做最后尝试(此时不再强求方向校准)
                log.warn("[电梯卡住恢复] 中转楼层重试{}次仍卡住,直接发送目标楼层{}做最后尝试",
                        MAX_RETRY_ATTEMPTS, retryTargetFloor);
                retryStartTime = now;
                lastFloorChangeMs = now;
                retryState = RetryState.RETRY_RETURNING;
                ElevatorConnector.getInstance().setSelectFloorForRetry(retryTargetFloor);
            } else {
                log.warn("[电梯卡住恢复] 目标楼层{}重试{}次仍卡住,放弃重试,记录日志不再上报报警",
                        retryTargetFloor, MAX_RETRY_ATTEMPTS);
                resetRetryStateLocked();
                if (routePhase != RoutePhase.NONE) {
                    log.warn("[方向校准] 重试放弃,终止任务(目标{}层)", routeTargetFloor);
                    resetRouteLocked();
                }
                stuckAlarmPending = false;
            }
            return;
        }

        // 换一个中转楼层重试(排除上次失败的)
        int newRetryFloor = pickRetryFloor(rawFloor, retryTargetFloor, lastTriedRetryFloor);
        log.warn("[电梯卡住恢复] 第{}/{}次重试:楼层{}→新中转{}{}→目标{}",
                retryAttemptCount, MAX_RETRY_ATTEMPTS, rawFloor, newRetryFloor,
                retryViaApproach ? "→起点" + retryApproachFloor : "", retryTargetFloor);
        lastTriedRetryFloor = retryFloorValue;
        retryFloorValue = newRetryFloor;
        retryStartTime = now;
        lastFloorChangeMs = now;
        retryState = RetryState.RETRY_MOVING;
        ElevatorConnector.getInstance().setSelectFloorForRetry(newRetryFloor);
    }

    /**
     * 清空重试状态(不改变方向校准任务)。调用方必须持有 routeLock。
     */
    private void resetRetryStateLocked() {
        retryState = RetryState.NORMAL;
        retryFloorValue = 0;
        retryTargetFloor = 0;
        retryStartTime = 0;
        retryAttemptCount = 0;
        lastTriedRetryFloor = 0;
        retryViaApproach = false;
        retryApproachFloor = 0;
        // 重试结束后已回到方向校准任务,给它一个新的无动作计时窗口
        if (routePhase != RoutePhase.NONE) {
            routeStageStartMs = System.currentTimeMillis();
            routeResendCount = 0;
        }
    }

    // ==================== 方向校准(固定起点层) ====================

    /**
     * 外部选层(机器人/平台通过MQTT调用),由 ElevatorConnector.setSelectFloor 转发。
     * 同一目标执行中:机器人约3秒重发一次,这里只重发当前执行段,不重新开始任务;
     * 不同目标:终止旧任务和重试,按新目标重新计算起点层。
     *
     * @return false 表示当前无法发送指令(未连接)
     */
    public boolean onExternalSelectFloor(int floor) {
        synchronized (routeLock) {
            if (routePhase != RoutePhase.NONE) {
                if (floor == routeTargetFloor) {
                    int leg = currentLegFloorLocked();
                    boolean sent = ElevatorConnector.getInstance().setSelectFloorForRetry(leg);
                    long now = System.currentTimeMillis();
                    if (now - lastRepeatSelectLogMs >= 10_000L) {
                        lastRepeatSelectLogMs = now;
                        log.info("[方向校准] 目标{}层执行中(阶段{}),重复选层,重发当前段{}层", floor, routePhase, leg);
                    }
                    return sent;
                }
                log.info("[方向校准] 收到新选层目标{}层,终止旧任务(旧目标{}层,阶段{})", floor, routeTargetFloor, routePhase);
                resetRetryStateLocked();
                resetRouteLocked();
                stuckAlarmPending = false;
            } else if (retryState != RetryState.NORMAL) {
                // 理论上重试不会脱离方向校准任务,兜底清理,避免残留
                resetRetryStateLocked();
                ElevatorConnector.getInstance().clearTargetFloor();
                stuckAlarmPending = false;
            }
            return startRouteLocked(floor);
        }
    }

    /**
     * 启动方向校准任务:先到目标层的固定起点层,再从起点层前往目标层。
     * 调用方必须持有 routeLock。
     */
    private boolean startRouteLocked(int targetFloor) {
        int approachFloor = pickApproachFloor(targetFloor);
        routeTargetFloor = targetFloor;
        routeApproachFloor = approachFloor;
        routeStartTimeNano = System.nanoTime();
        routeStageStartMs = System.currentTimeMillis();
        routeResendCount = 0;
        lastFloorChangeMs = System.currentTimeMillis();

        ElevatorResult latest = latestReceived;
        if (latest != null && latest.isLeveling() && latest.getFloor() == targetFloor) {
            // 已在目标层:不绕行、不屏蔽广播,保持旧行为直接发一次目标层指令
            log.info("[方向校准] 目标{}层:电梯已在目标层,直接发送目标层指令", targetFloor);
            boolean sent = ElevatorConnector.getInstance().setSelectFloorForRetry(targetFloor);
            if (!sent) {
                resetRouteLocked();
                return false;
            }
            routePhase = RoutePhase.NONE;
            routeTargetFloor = 0;
            routeApproachFloor = 0;
            routeStageStartMs = 0;
            routeResendCount = 0;
            ElevatorConnector.getInstance().clearTargetFloor();
            reportRecoveredIfPendingLocked(targetFloor);
            return true;
        }

        if (approachFloor <= 0 || approachFloor == targetFloor) {
            routePhase = RoutePhase.TO_TARGET;
            boolean sent = ElevatorConnector.getInstance().setSelectFloorForRetry(targetFloor);
            if (!sent) {
                resetRouteLocked();
                return false;
            }
            log.info("[方向校准] 目标{}层:无可用起点层,直接发送目标层", targetFloor);
            return true;
        }

        if (latest != null && latest.isLeveling() && latest.getFloor() == approachFloor) {
            routePhase = RoutePhase.TO_TARGET;
            boolean sent = ElevatorConnector.getInstance().setSelectFloorForRetry(targetFloor);
            if (!sent) {
                resetRouteLocked();
                return false;
            }
            log.info("[方向校准] 目标{}层:已在起点层{}层,直接发送目标层", targetFloor, approachFloor);
            return true;
        }

        routePhase = RoutePhase.TO_APPROACH;
        boolean sent = ElevatorConnector.getInstance().setSelectFloorForRetry(approachFloor);
        if (!sent) {
            resetRouteLocked();
            return false;
        }
        String currentFloor = latest != null && latest.isLeveling() ? String.valueOf(latest.getFloor()) : "未知";
        log.info("[方向校准] 目标{}层:当前{}层,先前往起点层{}层", targetFloor, currentFloor, approachFloor);
        return true;
    }

    /**
     * 处理方向校准任务的帧:到达起点层后发目标层,到达目标层后结束任务。
     * 调用方必须持有 routeLock。
     */
    private void handleRouteFrameLocked(ElevatorResult result) {
        if (routePhase == RoutePhase.NONE) return;

        // 任务启动前收到的旧帧不参与状态判断,避免旧平层帧把任务误判为已到达
        if (result.getReceiveTimeNano() < routeStartTimeNano) {
            return;
        }

        // 电梯已在目标层平层(含任务启动时恰好已在目标层):直接完成任务
        if (result.isLeveling() && result.getFloor() == routeTargetFloor) {
            int reachedFloor = routeTargetFloor;
            log.info("[方向校准] 已到达目标层{}层,任务完成", reachedFloor);
            resetRouteLocked();
            reportRecoveredIfPendingLocked(reachedFloor);
            return;
        }

        if (routePhase == RoutePhase.TO_APPROACH
                && result.isLeveling() && result.getFloor() == routeApproachFloor) {
            int targetFloor = routeTargetFloor;
            routePhase = RoutePhase.TO_TARGET;
            routeStageStartMs = System.currentTimeMillis();
            routeResendCount = 0;
            lastFloorChangeMs = System.currentTimeMillis();
            boolean sent = ElevatorConnector.getInstance().setSelectFloorForRetry(targetFloor);
            if (!sent) {
                log.warn("[方向校准] 到达起点层{}层,但发送目标层{}层失败,终止任务", routeApproachFloor, targetFloor);
                resetRouteLocked();
            } else {
                log.info("[方向校准] 已到达起点层{}层,发送目标层{}层", routeApproachFloor, targetFloor);
            }
            return;
        }

        // 电梯在动:不在此处判无动作超时,运动中卡住由原有卡住检测/重试处理
        long now = System.currentTimeMillis();
        if (result.isMoving()) {
            routeStageStartMs = now;
            return;
        }

        // 电梯一直无动作:重发当前段指令;多次仍无动作则放弃方向校准,恢复真实状态广播
        long noMoveMs = now - routeStageStartMs;
        if (noMoveMs < ROUTE_NO_MOVE_TIMEOUT_MS) {
            return;
        }
        int legFloor = routePhase == RoutePhase.TO_APPROACH ? routeApproachFloor : routeTargetFloor;
        if (routeResendCount < ROUTE_MAX_RESEND) {
            routeResendCount++;
            routeStageStartMs = now;
            boolean sent = ElevatorConnector.getInstance().setSelectFloorForRetry(legFloor);
            log.warn("[方向校准] 目标{}层:当前段{}层已{}秒无动作,重发指令(第{}/{}次) sent:{}",
                    routeTargetFloor, legFloor, noMoveMs / 1000, routeResendCount, ROUTE_MAX_RESEND, sent);
        } else {
            log.warn("[方向校准] 目标{}层:当前段{}层重发{}次仍无动作,放弃方向校准,恢复真实状态广播",
                    routeTargetFloor, legFloor, ROUTE_MAX_RESEND);
            resetRouteLocked();
            stuckAlarmPending = false;
        }
    }

    /**
     * 选择目标层的起点层:
     * - 目标层是最低可用层(一般是1层):取上方最近的可用层(一般是2层),最后一段下行;
     * - 其他目标层:取下方最近的可用层,最后一段上行。
     * 未使用楼层不在 Config.ELEVATOR_FLOORS 中,会自动跳过。
     *
     * @return 起点层;0 表示没有可用起点层(单层配置)
     */
    private int pickApproachFloor(int targetFloor) {
        int minFloor = Integer.MAX_VALUE;
        int nearestBelow = 0;
        int nearestAbove = 0;
        for (int f : Config.ELEVATOR_FLOORS) {
            if (f < minFloor) minFloor = f;
            if (f < targetFloor && f > nearestBelow) nearestBelow = f;
            if (f > targetFloor && (nearestAbove == 0 || f < nearestAbove)) nearestAbove = f;
        }
        if (targetFloor == minFloor) return nearestAbove;
        return nearestBelow;
    }

    /**
     * 当前正在执行的楼层指令(方向校准阶段或重试阶段)。
     * 调用方必须持有 routeLock。
     */
    private int currentLegFloorLocked() {
        int leg = ElevatorConnector.getInstance().getTargetFloor();
        if (leg > 0) return leg;
        if (retryState == RetryState.RETRY_MOVING) return retryFloorValue;
        if (retryState == RetryState.RETRY_TO_APPROACH) return retryApproachFloor;
        if (retryState == RetryState.RETRY_RETURNING) return retryTargetFloor;
        return routePhase == RoutePhase.TO_APPROACH ? routeApproachFloor : routeTargetFloor;
    }

    /** 终止方向校准任务并清空电梯当前段目标。调用方必须持有 routeLock。 */
    private void resetRouteLocked() {
        routePhase = RoutePhase.NONE;
        routeTargetFloor = 0;
        routeApproachFloor = 0;
        routeStartTimeNano = 0;
        routeStageStartMs = 0;
        routeResendCount = 0;
        ElevatorConnector.getInstance().clearTargetFloor();
    }

    /**
     * 终止方向校准任务与重试状态(就地模式/断线时调用),避免恢复后残留旧目标。
     */
    public void resetRouteAndRetry(String reason) {
        synchronized (routeLock) {
            if (retryState == RetryState.NORMAL && routePhase == RoutePhase.NONE) return;
            log.info("[方向校准] 终止任务(目标{}层,阶段{},重试{}):{}", routeTargetFloor, routePhase, retryState, reason);
            resetRetryStateLocked();
            resetRouteLocked();
            stuckAlarmPending = false;
        }
    }

    /**
     * 选择中转楼层:根据卡住时电梯返回的楼层,选离卡住楼层最远的可用楼层(确保跨楼层)
     *
     * @param stuckFloor   电梯卡住时返回的楼层(实际卡住位置)
     * @param targetFloor  原始目标楼层(需排除,避免选中目标本身)
     */
    private int pickRetryFloor(int stuckFloor, int targetFloor) {
        return pickRetryFloor(stuckFloor, targetFloor, 0);
    }

    /**
     * 选择中转楼层(带排除):排除上次失败的中转楼层,避免重复选择
     *
     * @param stuckFloor    电梯卡住时返回的楼层(实际卡住位置)
     * @param targetFloor   原始目标楼层(需排除)
     * @param excludeFloor  上次失败的中转楼层(0表示不排除)
     */
    private int pickRetryFloor(int stuckFloor, int targetFloor, int excludeFloor) {
        int retryFloor = stuckFloor;
        int maxDist = 0;
        for (int f : Config.ELEVATOR_FLOORS) {
            if (f != stuckFloor && f != targetFloor && f != excludeFloor) {
                int dist = Math.abs(f - stuckFloor);
                if (dist > maxDist) {
                    maxDist = dist;
                    retryFloor = f;
                }
            }
        }
        return retryFloor;
    }

    /**
     * 最近一次接收到的电梯状态(只读)
     */
    public ElevatorResult getLastResult() {
        return latestReceived;
    }

    /**
     * 检查占用电梯操作是否完成(基于最新接收帧,而非上次广播帧)
     */
    public boolean checkOccupiedSuccess(long userOccupyTime) {
        ElevatorResult latest = latestReceived;
        if (latest == null) return false;
        boolean timeFlag = (latest.getReceiveTimeNano() - userOccupyTime >= TimeUnit.MILLISECONDS.toNanos(500));
        return timeFlag && latest.isOccupiedSuccess();
    }

    public long getLastLoopTimeMs() {
        return lastLoopTimeMs;
    }

    /**
     * 看门狗触发:停止旧线程并启动新线程
     */
    public synchronized void restart() {
        log.info("[ElevatorResultHandler] 看门狗触发，重启线程");
        runFlag = false;
        if (worker != null) {
            worker.interrupt();
            try {
                worker.join(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        start();
    }

    public void stopRun() {
        runFlag = false;
        if (worker != null) {
            worker.interrupt();
        }
    }
}