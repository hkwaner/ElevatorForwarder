package org.example.demo2.elevator;

import org.example.demo2.LogicHandler;
import org.example.demo2.bean.OccupyUserInfo;
import org.example.demo2.utils.HexUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.text.SimpleDateFormat;
import java.util.Locale;

public class ElevatorResult implements Serializable {
    private static final Logger log = LoggerFactory.getLogger(ElevatorResult.class);

    private static SimpleDateFormat simpleDateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.CHINA);

    private byte[] originalData;        // [0]设备标识 [1]data0 轿厢楼层信息 [2]data1 电梯状态 [3]data2 机器人独占地址 [4]data3 保留 [5]CRC校验

    private transient long receiveTimeNano;       //接收到消息时的时间戳(纳秒时间戳)
    private long receiveTime;           //接收到消息的时间戳(毫秒)
    //接续获取到的信息

    //data0
    private boolean isLeveling;         // 轿厢是否在平层
    private int floor;                  // 轿厢停靠楼层
    private boolean isMovingUp;         // 电梯上行
    private boolean isMovingDown;       // 电梯下行
    private boolean isMoving;           // 电梯运动中

    //data1
    private String status;   // 电梯状态是否正常

    //data2
    private transient boolean isOccupiedError;    // 独占异常
    private transient boolean isOccupiedSuccess;     // 是否完成独占

    private String occupiedUser;        // 当前独占的用户id
    private String occupiedUserName;    // 当前独占的用户名称

    private String workMode;            // 当前工作模式 REMOTE(远程)/LOCAL(就地),网页端据此识别是否可远程控制

    private boolean isElevatorNormal;

    private ElevatorResult() {
    }

    /**
     * 处理从电梯服务接收到的消息
     */
    public static ElevatorResult convertMsg(byte[] data) {
        if (!checkCrc(data)) {
            log.info("ElevatorMsg 校验消息crc失败 data:{}", HexUtils.bytesToHexString(data));
            return null;
        }

        ElevatorResult msg = new ElevatorResult();
        msg.receiveTimeNano = System.nanoTime();
        msg.receiveTime = System.currentTimeMillis();
        msg.originalData = data;

        //解析data0
        msg.isLeveling = ((msg.originalData[1] | (byte) 0x1F) > 0 && (msg.originalData[1] >> 4) == 0); // 解析是否在平层 (((x | 1f) > 0) && ((x >> 4) == 0))

        int floorValue = msg.originalData[1] & STATUS_FLOOR_MASK;                 // 解析楼层
        msg.floor = floorValue > 0 ? floorValue : 0;                              // 0表示不在平层
        msg.isMovingUp = (msg.originalData[1] & STATUS_MOVING_UP) != 0;           // 解析上行状态
        msg.isMovingDown = (msg.originalData[1] & STATUS_MOVING_DOWN) != 0;       // 解析下行状态
        msg.isMoving = (msg.originalData[1] & STATUS_IN_MOTION) != 0 || msg.isMovingUp || msg.isMovingDown;             // 解析运动状态

        //解析data1
        if (msg.originalData[2] == STATUS_ELEVATOR_NORMAL) {// 解析电梯状态是否正常
            msg.isElevatorNormal = true;
            msg.status = "正常";
            if (msg.isMoving) msg.status = "运动中";
            if (msg.isMovingUp) msg.status = "上行中";
            if (msg.isMovingDown) msg.status = "下行中";
        } else {
            msg.isElevatorNormal = false;
            msg.status = decodeStatus(msg.originalData[2]);
        }

        //解析data2
        msg.isOccupiedError = msg.originalData[3] == STATUS_OCCUPIED_ERROR;  // 解析是否独占异常
        if (msg.isOccupiedError && "正常".equals(msg.status)) msg.status = "独占异常"; //优先显示data1 是否正常 之后再显示独占是否异常
        msg.isOccupiedSuccess = !msg.isOccupiedError && msg.originalData[3] == 0x02;//公版电梯服务没有判断锁面板是否完成

        OccupyUserInfo occupyUserInfo = LogicHandler.getInstance().getOccupyUserInfo();
        if (occupyUserInfo != null) {
            msg.occupiedUser = occupyUserInfo.getUserId();
            msg.occupiedUserName = occupyUserInfo.getUserName();
        }

        // 广播当前工作模式(就地/远程),让网页端/平台识别当前是否可远程控制
        msg.workMode = LogicHandler.getInstance().getWorkMode();


        //data3 不用

        return msg;
    }


    public int getFloor() {
        if (isLeveling && floor > 0) return floor;
        return 0;   // 0表示不在平层
    }

    public boolean isLeveling() {
        return isLeveling;
    }

    /**
     * 获取原始楼层值(不论是否在平层),用于卡住检测时跟踪楼层变化
     */
    public int getRawFloor() {
        return floor;
    }

    public boolean isMoving() {
        return isMoving || isMovingUp || isMovingDown;//不知道会不会出现 比如 电梯不在运动中 但是 有电梯上行 所以保险点当三个都为false才表示电梯不在运动中
    }

    public boolean isMovingUp() {
        return isMovingUp;
    }

    public boolean isMovingDown() {
        return isMovingDown;
    }

    public String getStatus() {
        return status;
    }

    public boolean isOccupiedError() {
        return isOccupiedError;
    }

    public String getOccupiedUser() {
        return occupiedUser;
    }

    protected long getReceiveTimeNano() {
        return receiveTimeNano;
    }

    public long getReceiveTime() {
        return receiveTime;
    }

    public byte[] getOriginalData() {
        return originalData;
    }

    public boolean isOccupiedSuccess() {
        return isOccupiedSuccess;
    }

    /**
     * 创建一个"运动中"覆盖副本:isMoving=true, isLeveling=false。
     * 重试期间广播用,防止机器人在中转楼层平层时误进出电梯。
     * 原始对象不受影响(latestReceived等仍读真实值)。
     */
    public ElevatorResult asMovingOverride() {
        return asMovingOverride("运动中(重试恢复)");
    }

    /**
     * 创建一个"运动中"覆盖副本,正常状态下显示指定文案。
     * 方向校准期间广播用,防止机器人在起点层平层时误进出电梯。
     * 原始对象不受影响(latestReceived等仍读真实值)。
     *
     * @param statusText 电梯状态正常时显示的文案
     */
    public ElevatorResult asMovingOverride(String statusText) {
        ElevatorResult copy = new ElevatorResult();
        copy.originalData = this.originalData;
        copy.receiveTimeNano = this.receiveTimeNano;
        copy.receiveTime = this.receiveTime;
        copy.isLeveling = false;
        copy.floor = this.floor;
        copy.isMovingUp = this.isMovingUp;
        copy.isMovingDown = this.isMovingDown;
        copy.isMoving = true;
        copy.isElevatorNormal = this.isElevatorNormal;
        copy.status = this.isElevatorNormal ? statusText : this.status;
        copy.isOccupiedError = this.isOccupiedError;
        copy.isOccupiedSuccess = this.isOccupiedSuccess;
        copy.occupiedUser = this.occupiedUser;
        copy.occupiedUserName = this.occupiedUserName;
        copy.workMode = this.workMode;
        return copy;
    }

    @Override
    public String toString() {
        return HexUtils.bytesToHexString(originalData) +
                ",平层:" + isLeveling +
                ",楼层:" + floor +
                ",上行:" + isMovingUp +
                ",下行:" + isMovingDown +
                ",运动:" + isMoving +
                ",状态:" + status +
                ",独占:[" + isOccupiedSuccess +
                "," + occupiedUser +
                "," + occupiedUserName + "]," +
                simpleDateFormat.format(receiveTime);
    }

    /**
     * 验证CRC（电梯消息）
     */
    private static boolean checkCrc(byte[] data) {
        if (data.length != 6) return false;
        byte calcCrc = HexUtils.getCRC(new byte[]{data[0], data[1], data[2], data[3], data[4]});
        return data[5] == calcCrc;
    }


    /// /////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    // 状态位定义
    public static final byte NOT_AT_FLOOR = (byte) 0x00;            // 0000 0000 - 不在平层
    public static final byte STATUS_FLOOR_MASK = (byte) 0x1F;       // 0001 1111 - 楼层 (0x01-0x1F对应1-31楼)
    public static final byte STATUS_MOVING_UP = (byte) 0x20;        // 0010 0000 - 上行标志
    public static final byte STATUS_MOVING_DOWN = (byte) 0x40;      // 0100 0000 - 下行标志
    public static final byte STATUS_IN_MOTION = (byte) 0x80;        // 1000 0000 - 运行中标志

    /**
     * 电梯状态 <br>
     * 0x00 正常状态 <br>
     * 0x01 检修状态 <br>
     * 0x02 相序故障 <br>
     * 0x03 接地故障 <br>
     * 0x04 运行次数 <br>
     * 0x05 急停故障 <br>
     * 0x06 门锁故障 <br>
     * 0x07 上限位故障 <br>
     * 0x08 下限位故障 <br>
     * 0x09 接触器粘连故障 <br>
     * 0x0a 继电器粘连故障 <br>
     * 0x0b 出站超时故障 <br>
     * 0x0c 运行超时故障 <br>
     * 0x0d 多站输入故障 <br>
     * 0x0e 锁梯状态 <br>
     * 0x0f 变频器故障 <br>
     * 0xff
     */
    public static final byte STATUS_ELEVATOR_NORMAL = 0x00;

    /**
     * 将 data1 状态字节解码为"中文 (0xXX)"展示形式:
     * 已知枚举返回对应中文并附原始状态值;未知状态返回"未知状态 (0xXX)"。
     * 正常状态(0x00)在此不处理,由调用方按运动状态显示纯中文。
     */
    private static String decodeStatus(byte raw) {
        String cn;
        switch (raw & 0xFF) {
            case 0x01: cn = "检修状态"; break;
            case 0x02: cn = "相序故障"; break;
            case 0x03: cn = "接地故障"; break;
            case 0x04: cn = "运行次数上限"; break;
            case 0x05: cn = "急停故障"; break;
            case 0x06: cn = "门锁故障"; break;
            case 0x07: cn = "上限位故障"; break;
            case 0x08: cn = "下限位故障"; break;
            case 0x09: cn = "接触器粘连故障"; break;
            case 0x0A: cn = "继电器粘连故障"; break;
            case 0x0B: cn = "出站超时故障"; break;
            case 0x0C: cn = "运行超时故障"; break;
            case 0x0D: cn = "多站输入故障"; break;
            case 0x0E: cn = "锁梯状态"; break;
            case 0x0F: cn = "变频器故障"; break;
            default:   cn = null; break;
        }
        if (cn == null) return HexUtils.byteToHexString(raw);  // 未知状态保持纯错误码,与历史一致
        return cn + " (0x" + HexUtils.byteToHexString(raw) + ")";
    }

    //独占异常
    public static final byte STATUS_OCCUPIED_ERROR = (byte) 0xFF;


}
