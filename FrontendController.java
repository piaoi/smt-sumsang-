//
// Source code recreated from a .class file by IntelliJ IDEA
// (powered by FernFlower decompiler)
//

package com.pangus.iot.web.controller;

import com.alibaba.druid.pool.DruidDataSource;
import com.pangus.iot.fa.dto.SysMsgDto;
import com.pangus.iot.fa.message.CommandMessage;
import com.pangus.iot.fa.message.ResultMessage;
import com.pangus.iot.fa.util.DevDtoForm;
import com.pangus.iot.fa.util.LibUtils;
import com.pangus.iot.fa.util.ResultDto;
import com.pangus.iot.web.base.AbstractSysMessageSource;
import com.pangus.iot.web.dao.ScDevDao;
import com.pangus.iot.web.dao.SysLogDao;
import com.pangus.iot.web.dto.PkgDto;
import com.pangus.iot.web.dto.ScDevConfigDto;
import com.pangus.iot.web.dto.ScDevDto;
import com.pangus.iot.web.dto.SysLogDto;
import com.pangus.iot.web.dto.SysPkgDtDto;
import com.pangus.iot.web.dto.SysPkgDto;
import com.pangus.iot.web.service.CommandSyncServ;
import com.pangus.iot.web.service.MongoStorageFact;
import com.pangus.iot.web.service.ScDevConfigService;
import com.pangus.iot.web.service.UpgradeService;
import com.pangus.iot.web.util.CheckUtils;
import com.pangus.iot.web.util.CommandSyncDto;
import com.pangus.iot.web.util.DateUtils;
import com.pangus.iot.web.util.DeviceStatusDto;
import com.pangus.iot.web.util.PartnerCodeHolder;
import com.pangus.iot.web.util.RequestUtils;
import com.pangus.iot.web.util.StatusDto;
import com.pangus.iot.web.util.license.FaLicenseLoad;
import com.pangus.iot.web.websocket.ClientWebSocketHandler;
import com.pangus.iot.web.websocket.DeviceWebSocketHandler;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeoutException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.BeanPropertyRowMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.multipart.MultipartHttpServletRequest;
import org.springframework.web.multipart.commons.CommonsMultipartResolver;

@Controller
@RequestMapping({"/FrontendControl"})
public class FrontendController {
    private final Logger logger = LoggerFactory.getLogger(FrontendController.class);
    @Autowired
    private MongoStorageFact storageFace;
    @Autowired
    private ScDevDao scDevDao;
    @Autowired
    JdbcTemplate jdbcTemplate;
    @Autowired
    private AbstractSysMessageSource messageSource;
    @Autowired
    private SysLogDao sysLogDao;
    @Autowired
    private CommandSyncServ commandSyncServ;
    @Autowired
    private DeviceWebSocketHandler deviceWebSocketHandler;
    @Autowired
    private ClientWebSocketHandler clientWebSocketHandler;
    @Autowired
    private ScDevConfigService scDevConfigsService;
    @Autowired
    private UpgradeService upgradeService;
    @Autowired
    DruidDataSource druidDataSource;
    @Autowired
    private FaLicenseLoad faLicenseLoader;

    public FrontendController() {
    }

    @ResponseBody
    @RequestMapping(
        value = {"/datasourceinfo"},
        method = {RequestMethod.GET}
    )
    public String datasourceinfo(HttpServletRequest request, HttpServletResponse response) {
        String str = "getActiveCount : " + this.druidDataSource.getActiveCount() + " | getMaxActive    : " + this.druidDataSource.getMaxActive() + " | getPoolingCount : " + this.druidDataSource.getPoolingCount() + " | getConnectCount : " + this.druidDataSource.getConnectCount();
        return str;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/GetInfoService"},
        method = {RequestMethod.GET}
    )
    public ResultDto<?> doGetInfoService(HttpServletRequest request, HttpServletResponse response) {
        ResultDto<StatusDto> result = new ResultDto("0000");

        try {
            Locale locale = RequestUtils.getLocale(request);
            SysLogDto sysLogDto = new SysLogDto(request, "E");
            CheckUtils checkUtils = new CheckUtils(this.messageSource, sysLogDto, locale);
            String partnerCode = request.getParameter("partnerCode") != null ? request.getParameter("partnerCode") : PartnerCodeHolder.getPartnerCode();
            checkUtils.checkIsEmpty("partnerCode", partnerCode, locale);
            result.setExtendData(new StatusDto());
            ((StatusDto)result.getExtendData()).setClientWebSocketHandler(this.clientWebSocketHandler.getDeviceList(partnerCode));
            ((StatusDto)result.getExtendData()).setDeviceWebSocketHandler(this.deviceWebSocketHandler.getDeviceList(partnerCode));
            ((StatusDto)result.getExtendData()).setCommandSyncWait(this.commandSyncServ.getIdList());
            result.setResultCode("0000");
        } catch (Exception e) {
            result.setResultCode("0001");
            result.setException(e.getMessage());
        }

        return result;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/GetSysMessageService"},
        method = {RequestMethod.POST}
    )
    public ResultDto<List<SysMsgDto>> doGetSysMessageService(HttpServletRequest request, HttpServletResponse response) {
        ResultDto<List<SysMsgDto>> resultDto = new ResultDto("0000", "");

        try {
            Locale locale = RequestUtils.getLocale(request);
            SysLogDto sysLogDto = new SysLogDto(request, "E");
            CheckUtils checkUtils = new CheckUtils(this.messageSource, sysLogDto, locale);
            String partnerCode = request.getParameter("partnerCode") != null ? request.getParameter("partnerCode") : PartnerCodeHolder.getPartnerCode();
            checkUtils.checkIsEmpty("partnerCode", partnerCode, locale);
            String strSql = "select w.key,w.cname,w.ename from sys_message w\nwhere w.partner_code=?";
            RowMapper<SysMsgDto> rowMapper = new BeanPropertyRowMapper(SysMsgDto.class);
            List<SysMsgDto> msgList = this.jdbcTemplate.query("select w.key,w.cname,w.ename from sys_message w\nwhere w.partner_code=?", new Object[]{partnerCode}, rowMapper);
            resultDto.setExtendData(msgList);
            resultDto.setResultCode("0000");
        } catch (Exception e) {
            resultDto.setResultCode("0001");
            resultDto.setException(e.getMessage());
        }

        return resultDto;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/GetScDevService"},
        method = {RequestMethod.POST}
    )
    public ResultDto<List<DevDtoForm>> doGetScDevService(HttpServletRequest request, HttpServletResponse response) {
        ResultDto<List<DevDtoForm>> resultDto = new ResultDto("0000", "");

        try {
            Locale locale = RequestUtils.getLocale(request);
            SysLogDto sysLogDto = new SysLogDto(request, "E");
            CheckUtils checkUtils = new CheckUtils(this.messageSource, sysLogDto, locale);
            String partnerCode = request.getParameter("partnerCode") != null ? request.getParameter("partnerCode") : PartnerCodeHolder.getPartnerCode();
            checkUtils.checkIsEmpty("partnerCode", partnerCode, locale);
            StringBuilder sBuilder = new StringBuilder();
            Object[] params = new Object[]{partnerCode, "Y"};
            sBuilder.append("select a.dev_id,a.partner_code, a.dev_code,a.md_code,b.md_cname,b.md_ename,b.type_code,c.type_cname,c.type_ename,\n");
            sBuilder.append("b.brand_code,d.brand_cname,d.brand_ename,a.driver_code,a.params,a.transmit_type,e.class_name,a.remark\n");
            sBuilder.append("from sc_dev a\n");
            sBuilder.append("left join sc_dev_model b  on a.partner_code = b.partner_code and a.md_code = b.md_code\n");
            sBuilder.append("left join sc_dev_type c   on a.partner_code = c.partner_code and b.type_code = c.type_code\n");
            sBuilder.append("left join sc_dev_brand d  on a.partner_code = d.partner_code and b.brand_code = d.brand_code\n");
            sBuilder.append("left join sc_dev_driver e on a.partner_code = e.partner_code and a.driver_code = e.driver_code \n");
            sBuilder.append("where (a.partner_code = ?) and (a.is_valid = ?) \n");
            String serachText = request.getParameter("serachText") == null ? "" : request.getParameter("serachText");
            serachText = "%" + serachText + "%";
            if (!"".equals(serachText)) {
                sBuilder.append("and (1 = 2\n");
                sBuilder.append("or a.dev_code like ?\n");
                sBuilder.append("or b.md_cname like ?\n");
                sBuilder.append("or b.md_ename like ?\n");
                sBuilder.append("or c.type_cname like ?\n");
                sBuilder.append("or c.type_ename like ?\n");
                sBuilder.append("or d.brand_cname like ?\n");
                sBuilder.append("or d.brand_ename like ?\n");
                sBuilder.append(")\n");
                params = new Object[]{partnerCode, "Y", serachText, serachText, serachText, serachText, serachText, serachText, serachText};
            }

            RowMapper<DevDtoForm> rowMapper = new BeanPropertyRowMapper(DevDtoForm.class);
            List<DevDtoForm> devList = this.jdbcTemplate.query(sBuilder.toString(), params, rowMapper);
            resultDto.setExtendData(devList);
            resultDto.setResultCode("0000");
        } catch (Exception e) {
            resultDto.setResultCode("0001");
            resultDto.setException(e.getMessage());
        }

        return resultDto;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/UpdateScDevService"},
        method = {RequestMethod.POST}
    )
    public ResultDto<?> doUpdateScDevService(HttpServletRequest request, @RequestBody ScDevDto scDevDto) {
        ResultDto<?> resultDto = new ResultDto("0000", "");

        try {
            Locale locale = RequestUtils.getLocale(request);
            SysLogDto logDto = new SysLogDto(request, "E");
            CheckUtils checkUtils = new CheckUtils(this.messageSource, logDto, locale);
            String partnerCode = StringUtils.isNotBlank(scDevDto.getPartnerCode()) ? scDevDto.getPartnerCode() : PartnerCodeHolder.getPartnerCode();
            checkUtils.checkIsEmpty("partnerCode", partnerCode, locale);
            checkUtils.checkIsEmpty("devCode", scDevDto.getDevCode(), locale);
            checkUtils.checkIsEmpty("devId", scDevDto.getDevId(), locale);
            int updateCount = this.scDevDao.updateByPrimaryKeySelective(scDevDto);
            if (updateCount != 1) {
                throw new RuntimeException(this.messageSource.getMessage("common.recordchanged", locale));
            }

            SysLogDto sysLogDto = new SysLogDto(request, "M");
            sysLogDto.setPartnerCode(partnerCode);
            sysLogDto.setDocNo(scDevDto.getDevCode());
            sysLogDto.setClientType(request.getAttribute("clientType").toString());
            this.sysLogDao.insertSelective(sysLogDto);
            resultDto.setResultCode("0000");
        } catch (Exception e) {
            resultDto.setResultCode("0001");
            resultDto.setException(e.getMessage());
        }

        return resultDto;
    }

    @RequestMapping(
        value = {"/GetAttachmentService"},
        method = {RequestMethod.POST}
    )
    public void doGetAttachmentById(HttpServletRequest request, HttpServletResponse response) {
        try {
            byte[] buffer = this.storageFace.getAttachment(request);
            response.setHeader("binaryReponse", "0000");

            try (OutputStream outputStream = response.getOutputStream()) {
                outputStream.write(buffer);
            }
        } catch (Exception e) {
            ResultDto<?> resultDto = new ResultDto("0001", e.getMessage());

            try {
                response.getWriter().write(LibUtils.serializeToJsonString(resultDto));
                response.getWriter().flush();
            } catch (IOException e1) {
                throw new RuntimeException(e1.getMessage(), e1);
            }
        }

    }

    @ResponseBody
    @RequestMapping(
        value = {"/DelAttachmentService"},
        method = {RequestMethod.POST}
    )
    public ResultDto<?> doDelAttachmentById(HttpServletRequest request) {
        ResultDto<?> resultDto = new ResultDto("0000", "");

        try {
            this.storageFace.delAttachment(request);
            resultDto.setResultCode("0000");
        } catch (Exception e) {
            resultDto.setResultCode("0001");
            resultDto.setException(e.getMessage());
        }

        return resultDto;
    }

    @CrossOrigin
    @ResponseBody
    @RequestMapping(
        value = {"/SimpleCommandService"},
        method = {RequestMethod.POST}
    )
    public ResultDto<?> doSimpleCommandService(@RequestBody CommandMessage message, HttpServletRequest request, HttpServletResponse response) {
        ResultDto<?> resultDto = new ResultDto("0000", "");

        try {
            SysLogDto sysLogDto = new SysLogDto(request, "E");
            Locale locale = RequestUtils.getLocale(request);
            CheckUtils checkUtils = new CheckUtils(this.messageSource, sysLogDto, locale);
            checkUtils.checkIsEmpty("id", message.getId(), locale);
            checkUtils.checkIsEmpty("partnerCode", message.getPartnerCode(), locale);
            checkUtils.checkIsEmpty("devCode", message.getDevCode(), locale);
            if (message.getTime() == null) {
                message.setTime(new Date());
            }

            ResultMessage resultMessage = this.storageFace.saveCommandMessage(request, message);
            if (StringUtils.isNotEmpty(resultMessage.getRefMsgId())) {
                CommandSyncDto syncDto = this.commandSyncServ.getWithDel(resultMessage.getRefMsgId());
                if (syncDto != null) {
                    String resultText = syncDto.getData();
                    ResultMessage tempResultMessage = (ResultMessage)LibUtils.parseJsonString(resultText, ResultMessage.class);
                    resultDto.setResultCode(((ResultDto)tempResultMessage.getBody()).getResultCode());
                    resultDto.setException(((ResultDto)tempResultMessage.getBody()).getException());
                }
            }
        } catch (Exception e) {
            resultDto.setResultCode("0001");
            resultDto.setException(e.getMessage());
            this.logger.error(e.getMessage(), e);
        }

        return resultDto;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/SimpleMessageService"},
        method = {RequestMethod.POST}
    )
    public ResultMessage doSimpleMessageService(HttpServletRequest request, HttpServletResponse response) {
        ResultMessage result = new ResultMessage("0001");

        try {
            result.setPartnerCode(PartnerCodeHolder.getPartnerCode() != null ? PartnerCodeHolder.getPartnerCode() : "-");
            result.setDevCode("");
            result = this.storageFace.saveSimpleMessage(request);
            if (StringUtils.isNotEmpty(result.getRefMsgId())) {
                CommandSyncDto syncDto = this.commandSyncServ.getWithDel(result.getRefMsgId());
                if (syncDto != null) {
                    return (ResultMessage)LibUtils.parseJsonString(syncDto.getData(), ResultMessage.class);
                }
            }

            ((ResultDto)result.getBody()).setResultCode("0000");
        } catch (TimeoutException var5) {
            ((ResultDto)result.getBody()).setResultCode("4000");
            ((ResultDto)result.getBody()).setException(this.messageSource.getMessage("common.timeout", RequestUtils.getLocale(request)));
        } catch (Exception e) {
            ((ResultDto)result.getBody()).setResultCode("0001");
            ((ResultDto)result.getBody()).setException(e.getMessage());
            this.logger.error(e.getMessage(), e);
        }

        return result;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/UploadMessageService"},
        method = {RequestMethod.POST}
    )
    public ResultMessage doUploadMessageService(HttpServletRequest request, HttpServletResponse response) {
        ResultMessage result = new ResultMessage("0001");

        try {
            result.setPartnerCode(PartnerCodeHolder.getPartnerCode() != null ? PartnerCodeHolder.getPartnerCode() : "-");
            result.setDevCode("");
            CommonsMultipartResolver multipartResolver = new CommonsMultipartResolver(request.getSession().getServletContext());
            if (!multipartResolver.isMultipart(request)) {
                throw new RuntimeException(this.messageSource.getMessage("common.content.invalid", RequestUtils.getLocale(request)));
            }

            this.faLicenseLoader.getLicense(result.getPartnerCode(), true, RequestUtils.getLocale(request));
            MultipartHttpServletRequest multiRequest = (MultipartHttpServletRequest)request;
            result = this.storageFace.saveMessage(multiRequest);
            if (StringUtils.isNotEmpty(result.getRefMsgId())) {
                CommandSyncDto syncDto = this.commandSyncServ.getWithDel(result.getRefMsgId());
                if (syncDto != null) {
                    return (ResultMessage)LibUtils.parseJsonString(syncDto.getData(), ResultMessage.class);
                }
            }

            ((ResultDto)result.getBody()).setResultCode("0000");
        } catch (TimeoutException var7) {
            ((ResultDto)result.getBody()).setResultCode("4000");
            ((ResultDto)result.getBody()).setException(this.messageSource.getMessage("common.timeout", RequestUtils.getLocale(request)));
        } catch (Exception e) {
            ((ResultDto)result.getBody()).setResultCode("0001");
            ((ResultDto)result.getBody()).setException(e.getMessage());
            this.logger.error(e.getMessage(), e);
        }

        return result;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/getAllBaseConfig"},
        method = {RequestMethod.POST}
    )
    public ResultDto<?> getAllBaseConfig(HttpServletRequest request, HttpServletResponse response) {
        ResultDto<List<ScDevConfigDto>> resultDto = new ResultDto("0000", "");

        try {
            SysLogDto sysLogDto = new SysLogDto(request, "E");
            Locale locale = RequestUtils.getLocale(request);
            CheckUtils checkUtils = new CheckUtils(this.messageSource, sysLogDto, locale);
            String partnerCode = request.getParameter("partnerCode");
            checkUtils.checkIsEmpty("partnerCode", partnerCode, locale);
            List<ScDevConfigDto> list = this.scDevConfigsService.getAllBaseConfig(partnerCode);
            resultDto.setExtendData(list);
        } catch (Exception e) {
            resultDto.setResultCode("0001");
            resultDto.setException(e.getMessage());
            this.logger.error(e.getMessage(), e);
        }

        return resultDto;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/BeginUpgradeService"},
        method = {RequestMethod.POST}
    )
    public ResultDto<?> doBeginUpgrade(@RequestBody SysPkgDto sysPkgDto) {
        ResultDto<?> result = new ResultDto("0001");

        try {
            this.upgradeService.doBeginUpgrade(sysPkgDto);
            result.setResultCode("0000");
        } catch (Exception e) {
            result.setResultCode("0001");
            result.setException(e.getMessage());
            this.logger.error(e.getMessage(), e);
        }

        return result;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/UploadPkgUpgradeService"},
        method = {RequestMethod.POST}
    )
    public ResultDto<?> doUpLoadPkg(@RequestBody SysPkgDtDto sysPkgDtDto) {
        ResultDto<?> result = new ResultDto("0001");

        try {
            this.upgradeService.doUpLoadPkg(sysPkgDtDto);
            result.setResultCode("0000");
        } catch (Exception e) {
            result.setResultCode("0001");
            result.setException(e.getMessage());
            this.logger.error(e.getMessage(), e);
        }

        return result;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/FinshUpgradeService"},
        method = {RequestMethod.POST}
    )
    public ResultDto<?> doFinshUpgrade(@RequestBody SysPkgDto sysPkgDto) {
        ResultDto<?> result = new ResultDto("0001");

        try {
            this.upgradeService.doFinshUpgrade(sysPkgDto);
            result.setResultCode("0000");
        } catch (Exception e) {
            result.setResultCode("0001");
            result.setException(e.getMessage());
            this.logger.error(e.getMessage(), e);
        }

        return result;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/DoGetCurrentVersion"},
        method = {RequestMethod.POST}
    )
    public ResultDto<PkgDto> doGetCurrentVersion() {
        ResultDto<PkgDto> result = new ResultDto("0001");

        try {
            result.setExtendData(this.upgradeService.doGetCurrentVersion("C"));
            result.setResultCode("0000");
        } catch (Exception e) {
            result.setResultCode("0001");
            result.setException(e.getMessage());
            this.logger.error(e.getMessage(), e);
        }

        return result;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/DoGetPkgDtDto"},
        method = {RequestMethod.POST}
    )
    public ResultDto<SysPkgDtDto> doGetPkgDtDto(@RequestBody SysPkgDtDto sysPkgDtDto) {
        ResultDto<SysPkgDtDto> result = new ResultDto("0001");

        try {
            result.setExtendData(this.upgradeService.doGetPkgDtDto(sysPkgDtDto));
            result.setResultCode("0000");
        } catch (Exception e) {
            result.setResultCode("0001");
            result.setException(e.getMessage());
            this.logger.error(e.getMessage(), e);
        }

        return result;
    }

    @ResponseBody
    @RequestMapping(
        value = {"/GetAllDeviceStatusInfo"},
        method = {RequestMethod.GET}
    )
    public ResultDto<?> doGetAllDeviceStatusInfo(HttpServletRequest request, HttpServletResponse response) {
        ResultDto<List<DeviceStatusDto>> result = new ResultDto("0000");

        try {
            Locale locale = RequestUtils.getLocale(request);
            SysLogDto sysLogDto = new SysLogDto(request, "E");
            CheckUtils checkUtils = new CheckUtils(this.messageSource, sysLogDto, locale);
            String partnerCode = request.getParameter("partnerCode") != null ? request.getParameter("partnerCode") : PartnerCodeHolder.getPartnerCode();
            checkUtils.checkIsEmpty("partnerCode", partnerCode, locale);
            List<String> onlineDevCodes = this.deviceWebSocketHandler.getDeviceList(partnerCode);
            boolean isTrue = onlineDevCodes.size() > 0;
            StringBuilder sBuilder = new StringBuilder();
            String time = DateUtils.getCurrentDate("yyyy-MM-dd HH:mm:ss");
            Object[] params = new Object[]{partnerCode, "Y"};
            sBuilder.append(" select a.dev_code,'offline' as status,'" + time + "' as time from sc_dev a ");
            sBuilder.append("  where  (a.partner_code = ?) and (a.is_valid = ?)  ");
            RowMapper<DeviceStatusDto> rowMapper = new BeanPropertyRowMapper(DeviceStatusDto.class);
            List<DeviceStatusDto> devList = this.jdbcTemplate.query(sBuilder.toString(), params, rowMapper);
            if (isTrue) {
                for(DeviceStatusDto deviceStatusDto : devList) {
                    if (onlineDevCodes.contains(deviceStatusDto.getDevCode())) {
                        deviceStatusDto.setStatus("online");
                    }
                }
            }

            result.setExtendData(devList);
            result.setResultCode("0000");
        } catch (Exception e) {
            result.setResultCode("0001");
            result.setException(e.getMessage());
        }

        return result;
    }
}
