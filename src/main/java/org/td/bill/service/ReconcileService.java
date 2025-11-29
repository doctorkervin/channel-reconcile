package org.td.bill.service;

import java.time.LocalDate;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

public class ReconcileService {
    // 注入 mapper / repository
    public void reconcile(LocalDate billDate, String channel) {
        List<ChannelBillDetail> bills = billMapper.findByBillDateAndChannel(billDate, channel);
        List<TradeOrder> local = tradeOrderMapper.findByBillDate(billDate);


        Map<String, TradeOrder> localMap = local.stream()
                .collect(Collectors.toMap(TradeOrder::getOrderId, Function.identity()));


        for (ChannelBillDetail bill : bills) {
            TradeOrder t = localMap.get(bill.getOrderId());
            if (t == null) {
                diffMapper.insert(buildDiff(bill, null, "MISSING_FROM_LOCAL"));
            } else {
                if (t.getAmount().compareTo(bill.getAmount()) != 0) {
                    diffMapper.insert(buildDiff(bill, t, "AMOUNT_NOT_MATCH"));
                }
                if (!Objects.equals(t.getStatus(), bill.getStatus())) {
                    diffMapper.insert(buildDiff(bill, t, "STATUS_NOT_MATCH"));
                }
            }
        }


// 找出本地有但渠道无的订单
        Set<String> billOrderIds = bills.stream().map(ChannelBillDetail::getOrderId).collect(Collectors.toSet());
        for (TradeOrder t : local) {
            if (!billOrderIds.contains(t.getOrderId())) {
                diffMapper.insert(buildDiff(null, t, "MISSING_FROM_CHANNEL"));
            }
        }
    }
}
