package org.example.demo2.elevator;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;

import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import org.example.demo2.Config;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 电梯连接器 - 作为 TCP 服务端，等待 5G CPE 连接，通过该连接与电梯通信
 */
public class ElevatorConnector {
    private static final Logger log = LoggerFactory.getLogger(ElevatorConnector.class);

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;           // 服务端监听 channel
    private volatile Channel clientChannel;   // 5G CPE 连接上来的 channel

    private volatile boolean runFlag = true;

    // 端口绑定失败重试配置
    private int bindRetryDelay = 5;
    private final int maxBindRetryDelay = 20;

    // 最后一次收到电梯数据的时间（毫秒）
    private volatile long lastReceiveTimeMs = System.currentTimeMillis();
    // 数据接收超时阈值（秒），超过此时间没收到数据则认为连接异常
    private static final int DATA_RECEIVE_TIMEOUT_SECONDS = 10;

    // 当前目标楼层(当前执行段,选层时记录,到达后清零),用于卡住检测
    private volatile int targetFloor = 0;

    private ElevatorConnector() {

    }

    private static final class InstanceHolder {
        private static final ElevatorConnector INSTANCE = new ElevatorConnector();
    }

    public static ElevatorConnector getInstance() {
        return InstanceHolder.INSTANCE;
    }

    public void start() {
        ElevatorResultHandler resultHandler = ElevatorResultHandler.getInstance();
        resultHandler.start();
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();
        doBind();
    }

    private void doBind() {
        if (!runFlag) return;

        ServerBootstrap bootstrap = new ServerBootstrap();

        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 128)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline()
                                .addLast(new OccupyHandler())
                                .addLast(new ElevatorMessageHandler());
                    }
                });

        log.info("[电梯] 正在监听端口：{}", Config.ELEVATOR_PORT);

        bootstrap.bind(Config.ELEVATOR_PORT).addListener((ChannelFutureListener) future -> {
            if (future.isSuccess()) {
                serverChannel = future.channel();
                bindRetryDelay = 5;
                log.info("[电梯] 端口监听成功，等待5G CPE连接...");
            } else {
                log.info("[电梯] 端口监听失败：{}", future.cause().getMessage());
                retryBind();
            }
        });
    }

    private void retryBind() {
        if (!runFlag) return;
        log.info("[电梯] {}秒后重试监听端口...", bindRetryDelay);
        workerGroup.schedule(this::doBind, bindRetryDelay, TimeUnit.SECONDS);
        bindRetryDelay = Math.min(bindRetryDelay * 2, maxBindRetryDelay);
    }

    public void stop() {
        log.info("[电梯] stop>");
        runFlag = false;
        ElevatorResultHandler.getInstance().stopRun();
        if (clientChannel != null) clientChannel.close();
        if (serverChannel != null) serverChannel.close();
        if (bossGroup != null) bossGroup.shutdownGracefully();
        if (workerGroup != null) workerGroup.shutdownGracefully();
        log.info("[电梯] stop<");
    }

    private boolean isConnected() {
        return clientChannel != null && clientChannel.isActive();
    }

    /**
     * 物理独占开关(volatile):远程模式默认开启,转发程序持梯;
     * 就地模式置false,释放独占并停止续占,让现场受控面板可人工选层。
     */
    private volatile boolean occupyEnabled = true;

    /**
     * 设置物理独占状态。
     * 远程:开启续占并立即申请独占。就地:立即主动释放并停止续占。
     *
     * @param enabled true=远程占用,false=就地释放
     */
    public void setOccupyEnabled(boolean enabled) {
        this.occupyEnabled = enabled;
        if (enabled) {
            log.info("[电梯] 切换为远程模式,申请物理独占");
            sendOccupyCommand();
        } else {
            log.info("[电梯] 切换为就地模式,释放物理独占");
            sendReleaseCommand();
            resetOccupyTracking();
        }
    }

    /**
     * 物理独占保持:向电梯发送占用指令(A0 00 12 00)。
     * 远程模式下转发程序从启动起始终持梯,由 OccupyHandler 每5秒无条件续占,
     * 既防止电梯约1分钟未收到独占指令自动释放,也能在电梯占用被外部解除后尽快重新抢占。
     * 就地模式下不发送,避免干扰现场人工选层。
     */
    private boolean sendOccupyCommand() {
        if (!isConnected() || !occupyEnabled) return false;
        ElevatorCommand command = ElevatorCommand.buildToElevatorMsg((byte) 0x00, (byte) 0x12, (byte) 0x00);
        log.info("保持独占 发送指令 command:{}", command);
        ByteBuf buffer = Unpooled.wrappedBuffer(command.getBytes());//将 byte[] 包装成 ByteBuf (不复制内存，直接使用原数组)
        clientChannel.writeAndFlush(buffer);
        return true;
    }

    /**
     * 物理释放:向电梯发送释放指令(A0 00 02 00),就地模式下让现场受控面板可人工选层。
     */
    private boolean sendReleaseCommand() {
        if (!isConnected()) return false;
        ElevatorCommand command = ElevatorCommand.buildToElevatorMsg((byte) 0x00, (byte) 0x02, (byte) 0x00);
        log.info("释放独占 发送指令 command:{}", command);
        ByteBuf buffer = Unpooled.wrappedBuffer(command.getBytes());
        clientChannel.writeAndFlush(buffer);
        return true;
    }

    /**
     * 就地模式下重置与独占相关的广播/选层跟踪,避免残留影响。
     */
    private void resetOccupyTracking() {
        targetFloor = 0;
        ElevatorResultHandler.getInstance().resetRouteAndRetry("就地模式");
    }

    /**
     * 外部选层(机器人/平台通过MQTT调用)。
     * 统一交给 ElevatorResultHandler 的方向校准任务处理:
     * 同一目标重复选层只重发当前执行段(机器人每3秒自动重发),
     * 不同目标会终止旧任务并按新目标重新计算起点层。
     */
    public boolean setSelectFloor(int floor) {
        if (!isConnected()) return false;
        return ElevatorResultHandler.getInstance().onExternalSelectFloor(floor);
    }

    /**
     * 内部选层(绕过外部选层拦截),供方向校准/重试逻辑调用。
     */
    public boolean setSelectFloorForRetry(int floor) {
        return isConnected() && doSendSelectFloor(floor);
    }

    private boolean doSendSelectFloor(int floor) {
        Channel channel = clientChannel;
        if (channel == null || !channel.isActive()) return false;
        targetFloor = floor;
        byte floorByte = (byte) (floor & 0xFF);
        ElevatorCommand command = ElevatorCommand.buildToElevatorMsg(floorByte, (byte) 0x12, (byte) 0x00);
        log.info("setSelectFloor 发送指令 floor:{} command:{}", floor, command);
        ByteBuf buffer = Unpooled.wrappedBuffer(command.getBytes());
        channel.writeAndFlush(buffer);
        return true;
    }

    public int getTargetFloor() {
        return targetFloor;
    }

    public void clearTargetFloor() {
        targetFloor = 0;
    }

    /**
     * 检查是否长时间未收到电梯数据
     * @return true 表示超时，需要处理
     */
    public boolean isDataReceiveTimeout() {
        if (!isConnected()) return false;  // 没有连接时不判断超时
        long elapsed = System.currentTimeMillis() - lastReceiveTimeMs;
        return elapsed > DATA_RECEIVE_TIMEOUT_SECONDS * 1000L;
    }

    /**
     * 电梯消息处理器
     */
    private class ElevatorMessageHandler extends ByteToMessageDecoder {
        private int failCount;

        @Override
        public void channelActive(ChannelHandlerContext ctx) throws Exception {
            clientChannel = ctx.channel();
            lastReceiveTimeMs = System.currentTimeMillis();
            log.info("[电梯] 5G CPE已连接: {}", ctx.channel().remoteAddress());
            // 新连接建立时清空可能残留的方向校准/重试任务,避免向旧目标发指令
            ElevatorResultHandler.getInstance().resetRouteAndRetry("电梯连接建立");
            // DTU/5G CPE 连上后立即申请物理独占,保证从建立连接起就持梯(就地模式内部会跳过)
            sendOccupyCommand();
            super.channelActive(ctx);
        }

        @Override
        protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
            // 1. 只要缓冲区里有数据，就一直尝试解析
            while (in.isReadable()) {
                // --- 场景 A: 半包 (留着) ---
                // 如果不够 6 个字节，直接跳出循环。
                // ByteToMessageDecoder 会自动保留这些数据，等下次凑够了再来。
                if (in.readableBytes() < 6) {
                    log.info("长度不够6位等下次");
                    break;
                }

                // --- 尝试读取一个完整的包 ---
                // 标记当前位置，万一校验失败，我们要回退
                in.markReaderIndex();

                byte[] frameBytes = new byte[6];
                in.readBytes(frameBytes);

                // --- 场景 B & C: 校验 ---
                ElevatorResult result = ElevatorResult.convertMsg(frameBytes);

                if (result != null) {
                    // --- 场景 B: 对的 (往下传) ---
                    // 校验成功，把结果放入 out，Netty 会自动传给下一个 Handler
                    //out.add(result);
                    log.info("解析到消息 result:{}", result);
                    ElevatorResultHandler.getInstance().submit(result);
                    lastReceiveTimeMs = System.currentTimeMillis();
                    failCount = 0; // 重置错误计数
                    // 继续 while 循环，看看后面是不是还粘着一个包
                } else {
                    // --- 场景 C: 错的 (丢弃) ---
                    // 校验失败！

                    // 1. 回退指针（因为刚才 readBytes(6) 把指针移走了）
                    in.resetReaderIndex();

                    // 2. 丢弃 1 个字节（这是关键！跳过这个错误的帧头）
                    byte discardedByte = in.readByte();
                    failCount++;
                    log.info("CRC校验失败，丢弃 1 字节(0x{}) 尝试重对齐... 当前失败次数: {}", String.format("%02X", discardedByte), failCount);
                    if (failCount > 10) {
                        log.info("连续校验失败，可能流控失控，清空缓冲区");
                        in.clear(); // 防止死循环
                        failCount = 0;
                    }
                    // 继续 while 循环，立刻检查下一个字节是不是正确的帧头
                }
            }
        }


        @Override
        public void channelInactive(ChannelHandlerContext ctx) throws Exception {
            log.info("[电梯] 5G CPE连接断开: {}", ctx.channel().remoteAddress());
            if (clientChannel == ctx.channel()) {
                clientChannel = null;
            }
            // 断线后清空方向校准/重试任务,避免重连后残留旧目标乱发指令
            ElevatorResultHandler.getInstance().resetRouteAndRetry("电梯连接断开");
            // 服务端模式：不主动重连，等待5G CPE自行重连
            super.channelInactive(ctx);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            // 捕获异常但不关闭连接，避免因偶发异常导致连接被默认机制断开
            log.warn("[电梯] 通道异常，但不主动关闭连接: {}", cause.getMessage());
        }
    }

    /**
     * 维护 占用用户状态 如果持续5秒钟超时没有写操作 则发送一次当前独占电梯的信息
     */
    private class OccupyHandler extends IdleStateHandler {
        public OccupyHandler() {
            // 直接在构造函数设置时间：5秒无写操作触发。5秒一次
            super(0, 5, 0, TimeUnit.SECONDS);
        }

        @Override
        protected void channelIdle(ChannelHandlerContext ctx, IdleStateEvent evt) {
            if (evt.state() == IdleState.WRITER_IDLE) {
                if (ctx.channel() == null || !ctx.channel().isActive()) return;
                // 远程模式:无条件续占,防止电梯约1分钟未收到独占指令自动释放;
                // 就地模式:occupyEnabled=false,不发送,让现场面板可人工选层
                sendOccupyCommand();
            }
        }
    }
}
