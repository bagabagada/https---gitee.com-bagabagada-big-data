package com.bigdata.controller;

import com.bigdata.service.DataHealthService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * 系统健康检查控制器
 */
@RestController
@RequestMapping("/api/health")
@CrossOrigin(origins = "*")
public class HealthController {

    @Autowired
    private DataHealthService dataHealthService;

    /**
     * 数据链路健康情况
     */
    @GetMapping("/data")
    public Map<String, Object> getDataHealth() {
        return dataHealthService.getHealth();
    }
}
