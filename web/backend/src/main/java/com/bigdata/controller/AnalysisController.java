package com.bigdata.controller;

import com.bigdata.service.AnalysisService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

/**
 * 数据分析控制器
 */
@RestController
@RequestMapping(value = "/api/analysis", produces = "application/json;charset=UTF-8")
@CrossOrigin(origins = "*")
public class AnalysisController {

    @Autowired
    private AnalysisService analysisService;

    /**
     * 获取月度统计
     */
    @GetMapping("/monthly")
    public Map<String, Object> getMonthlyAnalysis(
            @RequestParam(required = false) String province,
            @RequestParam String yearMonth) {
        return analysisService.getMonthlyAnalysis(province, yearMonth);
    }

    /**
     * 获取年度统计
     */
    @GetMapping("/yearly")
    public Map<String, Object> getYearlyAnalysis(
            @RequestParam(required = false) String province,
            @RequestParam int year) {
        return analysisService.getYearlyAnalysis(province, year);
    }

    /**
     * 获取区域对比数据
     */
    @GetMapping("/region/compare")
    public Map<String, Object> getRegionCompare(
            @RequestParam String startDate,
            @RequestParam String endDate) {
        return analysisService.getRegionCompare(startDate, endDate);
    }

    /**
     * 获取价格波动分析
     */
    @GetMapping("/volatility")
    public Map<String, Object> getVolatility(
            @RequestParam(required = false) String province,
            @RequestParam String startDate,
            @RequestParam String endDate) {
        return analysisService.getVolatility(province, startDate, endDate);
    }

    /**
     * 获取热点地区
     */
    @GetMapping("/hot/regions")
    public Map<String, Object> getHotRegions(
            @RequestParam String startDate,
            @RequestParam String endDate) {
        return analysisService.getHotRegions(startDate, endDate);
    }

    /**
     * 获取所有省份列表
     */
    @GetMapping("/provinces")
    public Map<String, Object> getProvinces() {
        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");
        result.put("data", analysisService.getProvinces());
        return result;
    }
}