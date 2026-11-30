//
// Source code recreated from a .class file by IntelliJ IDEA
// (powered by FernFlower decompiler)
//

package com.pangus.iot.web.service;

import com.mongodb.DBObject;
import com.pangus.iot.fa.message.CommandDto;
import com.pangus.iot.fa.message.CommandMessage;
import com.pangus.iot.fa.message.MessageType;
import com.pangus.iot.fa.message.ResultMessage;
import com.pangus.iot.fa.util.LibUtils;
import com.pangus.iot.fa.util.ResultDto;
import com.pangus.iot.web.base.AbstractSysMessageSource;
import com.pangus.iot.web.dto.FactMsgDto;
import com.pangus.iot.web.dto.SysLogDto;
import com.pangus.iot.web.util.CheckUtils;
import com.pangus.iot.web.util.CommandSyncDto;
import com.pangus.iot.web.util.GlobalConfig;
import com.pangus.iot.web.util.PartnerCodeHolder;
import com.pangus.iot.web.util.RequestUtils;
import com.pangus.iot.web.util.StorageFace;
import java.io.BufferedReader;
import java.util.Date;
import java.util.Locale;
import java.util.Map;
import javax.servlet.http.HttpServletRequest;
import org.apache.commons.lang3.StringUtils;
import org.bson.Document;
import org.bson.types.Binary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.multipart.MultipartHttpServletRequest;

@Service
public class MongoStorageFact implements StorageFace {
    private final Logger logger = LoggerFactory.getLogger(MongoStorageFact.class);
    private final boolean isCluster = GlobalConfig.getInstance().getProperty("cluster", "N").toUpperCase().equals("Y");
    public static final String COLLECTION_DEVOUT = ".devOut";
    public static final String COLLECTION_DEVIN = ".devIn";
    public static final String COLLECTION_ATTS = ".atts";
    @Autowired
    private AbstractSysMessageSource messageSource;
    @Autowired
    private JmsServ jmsServ;
    @Autowired
    private ClientWebSocketServ clientWebSocketServ;
    @Autowired
    private DeviceWebSocketServ deviceWebSocketServ;
    @Autowired
    private MongoTemplate mongoTemplate;
    @Autowired
    private CommandSyncServ commandSyncServ;

    public MongoStorageFact() {
    }

    private void checkMessage(HttpServletRequest request, Document document) {
        if (StringUtils.isBlank(document.getString("_id"))) {
            throw new RuntimeException(this.messageSource.getMessage("common.msg._id.empty", RequestUtils.getLocale(request)));
        } else if (StringUtils.isBlank(document.getString("type"))) {
            throw new RuntimeException(this.messageSource.getMessage("common.msg.messagetype.empty", RequestUtils.getLocale(request)));
        } else {
            String messageType = document.getString("type");
            if (!messageType.equals(MessageType.Content.toString()) && !messageType.equals(MessageType.Command.toString()) && !messageType.equals(MessageType.Result.toString())) {
                throw new RuntimeException(this.messageSource.getMessage("common.msg.messagetype.invalid", RequestUtils.getLocale(request)));
            } else if (StringUtils.isBlank(document.getString("partnerCode"))) {
                throw new RuntimeException(this.messageSource.getMessage("common.msg.partnercode.empty", RequestUtils.getLocale(request)));
            } else if (StringUtils.isBlank(document.getString("devCode"))) {
                this.logger.error("----设备编码信息为空,document:" + LibUtils.serializeToJsonString(document));
                throw new RuntimeException(this.messageSource.getMessage("common.msg.devcode.empty", RequestUtils.getLocale(request)));
            }
        }
    }

    public ResultMessage saveCommandMessage(HttpServletRequest request, CommandMessage message) {
        ResultMessage result = new ResultMessage();

        try {
            boolean isCommandMessage = false;
            String bodySource = message.toJsonString();
            Document document = Document.parse(bodySource);
            this.checkMessage(request, document);
            result.setPartnerCode(document.getString("partnerCode"));
            result.setDevCode(document.getString("devCode"));
            result.setRefMsgId(document.getString("_id"));
            String messageType = document.getString("type");
            isCommandMessage = messageType.equals(MessageType.Command.toString());
            if (!isCommandMessage) {
                throw new RuntimeException(this.messageSource.getMessage("common.msg.messagetype.invalid", RequestUtils.getLocale(request)));
            } else if (!((CommandDto)message.getBody()).getSubType().equals("client") && !((CommandDto)message.getBody()).getSubType().equals("device")) {
                throw new RuntimeException(this.messageSource.getMessage("common.subtype.invalid", RequestUtils.getLocale(request)));
            } else if (((CommandDto)message.getBody()).getSubType().equals("device") && !this.deviceWebSocketServ.isOnline(message.getPartnerCode(), message.getDevCode())) {
                throw new RuntimeException(this.messageSource.getMessage("common.client.devicenotonline", RequestUtils.getLocale(request)) + ":" + result.getDevCode());
            } else {
                String collectionName = "";
                if (((CommandDto)message.getBody()).getSubType().equals("device")) {
                    collectionName = message.getPartnerCode() + ".devIn";
                } else {
                    collectionName = message.getPartnerCode() + ".devOut";
                }

                document.put("time", new Date());
                CommandSyncDto asyncDto = this.commandSyncServ.putIfAbsent(result.getRefMsgId(), new CommandSyncDto());
                if (asyncDto != null) {
                    throw new RuntimeException(this.messageSource.getMessage("common.command.progress", RequestUtils.getLocale(request)));
                } else {
                    this.mongoTemplate.insert(document, collectionName);
                    FactMsgDto factMsgDto = new FactMsgDto(result.getPartnerCode(), result.getDevCode(), bodySource);
                    if (((CommandDto)message.getBody()).getSubType().equals("device")) {
                        if (this.isCluster) {
                            this.jmsServ.sendToDeviceMessage(factMsgDto);
                        } else {
                            this.deviceWebSocketServ.sendMessage(factMsgDto);
                        }
                    } else {
                        this.jmsServ.sendMessage(factMsgDto);
                        if (this.isCluster) {
                            this.jmsServ.sendTopictMessage(factMsgDto);
                        } else {
                            this.clientWebSocketServ.sendMessage(factMsgDto);
                        }
                    }

                    return result;
                }
            }
        } catch (Exception e) {
            this.commandSyncServ.remove(result.getRefMsgId());
            throw new RuntimeException(e.getMessage(), e);
        }
    }

    public ResultMessage saveSimpleMessage(HttpServletRequest request) {
        ResultMessage result = new ResultMessage();
        boolean isCommandMessage = false;

        try {
            boolean isResultMessage = false;
            String commandSubType = "";
            String bodySource = "{}";
            String refMsgId = "";
            StringBuilder sBuilder = new StringBuilder();

            try (BufferedReader reader = request.getReader()) {
                String sLine = null;

                while((sLine = reader.readLine()) != null) {
                    sBuilder.append(sLine).append("\n");
                }

                bodySource = sBuilder.toString();
            }

            Document document = Document.parse(bodySource);
            this.checkMessage(request, document);
            result.setPartnerCode(document.getString("partnerCode"));
            result.setDevCode(document.getString("devCode"));
            String messageType = document.getString("type");
            isCommandMessage = messageType.equals(MessageType.Command.toString());
            isResultMessage = messageType.equals(MessageType.Result.toString());
            if (isResultMessage) {
                refMsgId = document.getString("refMsgId");
            }

            if (isCommandMessage) {
                result.setRefMsgId(document.getString("_id"));
                commandSubType = ((CommandDto)((CommandMessage)LibUtils.parseJsonString(bodySource, CommandMessage.class)).getBody()).getSubType();
                if (!commandSubType.equals("client") && !commandSubType.equals("device")) {
                    throw new RuntimeException(this.messageSource.getMessage("common.subtype.invalid", RequestUtils.getLocale(request)));
                }
            }

            if (isCommandMessage && commandSubType.equals("device") && !this.deviceWebSocketServ.isOnline(result.getPartnerCode(), result.getDevCode())) {
                throw new RuntimeException(this.messageSource.getMessage("common.client.devicenotonline", RequestUtils.getLocale(request)) + ":" + result.getDevCode());
            } else {
                document.put("time", new Date());
                String collectionName = "";
                if (isCommandMessage && commandSubType.equals("device")) {
                    collectionName = result.getPartnerCode() + ".devIn";
                } else {
                    collectionName = result.getPartnerCode() + ".devOut";
                }

                this.mongoTemplate.insert(document, collectionName);
                FactMsgDto factMsgDto = new FactMsgDto(result.getPartnerCode(), result.getDevCode(), bodySource);
                if (isCommandMessage) {
                    CommandSyncDto syncDto = this.commandSyncServ.putIfAbsent(result.getRefMsgId(), new CommandSyncDto());
                    if (syncDto != null) {
                        throw new RuntimeException(this.messageSource.getMessage("common.command.progress", RequestUtils.getLocale(request)));
                    }

                    if (commandSubType.equals("device")) {
                        if (this.isCluster) {
                            this.jmsServ.sendToDeviceMessage(factMsgDto);
                        } else {
                            this.deviceWebSocketServ.sendMessage(factMsgDto);
                        }
                    } else {
                        this.jmsServ.sendMessage(factMsgDto);
                        if (this.isCluster) {
                            this.jmsServ.sendTopictMessage(factMsgDto);
                        } else {
                            this.clientWebSocketServ.sendMessage(factMsgDto);
                        }
                    }
                } else {
                    if (isResultMessage && StringUtils.isNotEmpty(refMsgId)) {
                        if (this.isCluster) {
                            this.jmsServ.sendResultMessage(factMsgDto);
                        } else {
                            CommandSyncDto syncDto = this.commandSyncServ.get(refMsgId);
                            if (syncDto != null) {
                                syncDto.setData(bodySource);
                                syncDto.getCountDownLatch().countDown();
                            }
                        }
                    }

                    this.jmsServ.sendMessage(factMsgDto);
                    if (this.isCluster) {
                        this.jmsServ.sendTopictMessage(factMsgDto);
                    } else {
                        this.clientWebSocketServ.sendMessage(factMsgDto);
                    }
                }

                ((ResultDto)result.getBody()).setResultCode("0000");
                return result;
            }
        } catch (Exception e) {
            if (isCommandMessage) {
                this.commandSyncServ.remove(result.getRefMsgId());
            }

            this.logger.error(e.getMessage(), e);
            throw new RuntimeException(e.getMessage(), e);
        }
    }

    public ResultMessage saveMessage(MultipartHttpServletRequest request) {
        ResultMessage result = new ResultMessage();
        boolean isCommandMessage = false;
        boolean isResultMessage = false;
        String commandSubType = "";
        String collectionName = "";

        try {
            String bodySource = "{}";
            String refMsgId = "";

            for(Map.Entry<String, MultipartFile> entity : request.getFileMap().entrySet()) {
                if (((String)entity.getKey()).equals("4df5cb1b3cc14a44b7abf8d4af0be57c")) {
                    bodySource = new String(((MultipartFile)entity.getValue()).getBytes(), "utf-8");
                    Document document = Document.parse(bodySource);
                    this.checkMessage(request, document);
                    result.setPartnerCode(document.getString("partnerCode"));
                    result.setDevCode(document.getString("devCode"));
                    String messageType = document.getString("type");
                    isCommandMessage = messageType.equals(MessageType.Command.toString());
                    isResultMessage = messageType.equals(MessageType.Result.toString());
                    if (isResultMessage) {
                        refMsgId = document.getString("refMsgId");
                    }

                    if (isCommandMessage) {
                        result.setRefMsgId(document.getString("_id"));
                        commandSubType = ((CommandDto)((CommandMessage)LibUtils.parseJsonString(bodySource, CommandMessage.class)).getBody()).getSubType();
                        if (!commandSubType.equals("client") && !commandSubType.equals("device")) {
                            throw new RuntimeException(this.messageSource.getMessage("common.subtype.invalid", RequestUtils.getLocale(request)));
                        }
                    }

                    if (isCommandMessage && commandSubType.equals("device") && !this.deviceWebSocketServ.isOnline(result.getPartnerCode(), result.getDevCode())) {
                        throw new RuntimeException(this.messageSource.getMessage("common.client.devicenotonline", RequestUtils.getLocale(request)) + ":" + result.getDevCode());
                    }

                    document.put("time", new Date());
                    if (isCommandMessage && commandSubType.equals("device")) {
                        collectionName = result.getPartnerCode() + ".devIn";
                    } else {
                        collectionName = result.getPartnerCode() + ".devOut";
                    }

                    this.mongoTemplate.insert(document, collectionName);
                } else {
                    Document document = new Document("_id", entity.getKey());
                    document.append("time", new Date());
                    document.append("data", ((MultipartFile)entity.getValue()).getBytes());
                    this.mongoTemplate.insert(document, result.getPartnerCode() + ".atts");
                }
            }

            FactMsgDto factMsgDto = new FactMsgDto(result.getPartnerCode(), result.getDevCode(), bodySource);
            if (isCommandMessage) {
                CommandSyncDto syncDto = this.commandSyncServ.putIfAbsent(result.getRefMsgId(), new CommandSyncDto());
                if (syncDto != null) {
                    throw new RuntimeException(this.messageSource.getMessage("common.command.progress", RequestUtils.getLocale(request)));
                }

                if (commandSubType.equals("device")) {
                    if (this.isCluster) {
                        this.jmsServ.sendToDeviceMessage(factMsgDto);
                    } else {
                        this.deviceWebSocketServ.sendMessage(factMsgDto);
                    }
                } else {
                    this.jmsServ.sendMessage(factMsgDto);
                    if (this.isCluster) {
                        this.jmsServ.sendTopictMessage(factMsgDto);
                    } else {
                        this.clientWebSocketServ.sendMessage(factMsgDto);
                    }
                }
            } else {
                if (isResultMessage && StringUtils.isNotEmpty(refMsgId)) {
                    if (this.isCluster) {
                        this.jmsServ.sendResultMessage(factMsgDto);
                    } else {
                        CommandSyncDto syncDto = this.commandSyncServ.get(refMsgId);
                        if (syncDto != null) {
                            syncDto.setData(bodySource);
                            syncDto.getCountDownLatch().countDown();
                        }
                    }
                }

                this.jmsServ.sendMessage(factMsgDto);
                if (this.isCluster) {
                    this.jmsServ.sendTopictMessage(factMsgDto);
                } else {
                    this.clientWebSocketServ.sendMessage(factMsgDto);
                }
            }

            ((ResultDto)result.getBody()).setResultCode("0000");
            return result;
        } catch (Exception e) {
            if (isCommandMessage) {
                this.commandSyncServ.remove(result.getRefMsgId());
            }

            this.logger.error(e.getMessage(), e);
            throw new RuntimeException(e.getMessage(), e);
        }
    }

    public byte[] getAttachment(HttpServletRequest request) {
        Locale locale = RequestUtils.getLocale(request);
        SysLogDto logDto = new SysLogDto(request, "E");
        CheckUtils checkUtils = new CheckUtils(this.messageSource, logDto, locale);
        String partnerCode = StringUtils.isNotBlank(request.getParameter("partnerCode")) ? request.getParameter("partnerCode") : PartnerCodeHolder.getPartnerCode();
        checkUtils.checkIsEmpty("partnerCode", partnerCode, locale);
        String attachmentId = StringUtils.isNotBlank(request.getParameter("attachmentId")) ? request.getParameter("attachmentId") : "";
        checkUtils.checkIsEmpty("attachmentId", attachmentId, locale);
        Document document = (Document)this.mongoTemplate.findById(attachmentId, DBObject.class, partnerCode + ".atts");
        if (document == null) {
            throw new RuntimeException(this.messageSource.getMessage("common.msg.attatchment.nodefined", RequestUtils.getLocale(request)));
        } else {
            Binary binaryData = (Binary)document.get("data");
            return binaryData != null ? binaryData.getData() : new byte[0];
        }
    }

    public void delAttachment(HttpServletRequest request) {
        Locale locale = RequestUtils.getLocale(request);
        SysLogDto logDto = new SysLogDto(request, "E");
        CheckUtils checkUtils = new CheckUtils(this.messageSource, logDto, locale);
        String partnerCode = StringUtils.isNotBlank(request.getParameter("partnerCode")) ? request.getParameter("partnerCode") : PartnerCodeHolder.getPartnerCode();
        checkUtils.checkIsEmpty("partnerCode", partnerCode, locale);
        String attachmentId = StringUtils.isNotBlank(request.getParameter("attachmentId")) ? request.getParameter("attachmentId") : "";
        checkUtils.checkIsEmpty("attachmentId", attachmentId, locale);
        Query query = new Query();
        query.addCriteria(Criteria.where("_id").is(attachmentId));
        this.mongoTemplate.remove(query, partnerCode + ".atts");
    }
}
