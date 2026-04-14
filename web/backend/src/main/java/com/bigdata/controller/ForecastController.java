package com.bigdata.controller;

import com.bigdata.service.ForecastService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * 预测控制器
 */
@RestController
@RequestMapping(value = "/api/forecast", produces = "application/json;charset=UTF-8")
@CrossOrigin(origins = "*")
public class ForecastController {

    @Autowired
    private ForecastService forecastService;

    /**
     * 获取预测结果
     */
    @GetMapping("/result")
    public Map<String, Object> getForecast(
            @RequestParam(required = false) String category,
            @RequestParam(required = false, name = "Classification") String classification,
            @RequestParam String date) {
        return forecastService.getForecast(category, classification, date);
    }

    /**
     * 获取未来N天预测
     */
    @GetMapping("/future")
    public Map<String, Object> getFutureForecast(
            @RequestParam(required = false) String category,
            @RequestParam(required = false, name = "Classification") String classification,
            @RequestParam(defaultValue = "7") int days) {
        return forecastService.getFutureForecast(category, classification, days);
    }

    /**
     * 触发预测任务
     */
    @PostMapping("/run")
    public Map<String, Object> runForecast(
            @RequestParam(required = false) String category,
            @RequestParam(required = false, name = "Classification") String classification) {
        return forecastService.runForecast(category, classification);
    }

    /**
     * 获取预测筛选项元数据
     */
    @GetMapping("/filters")
    public Map<String, Object> getFilterOptions() {
        return forecastService.getFilterOptions();
    }
}