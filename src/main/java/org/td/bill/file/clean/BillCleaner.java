package org.td.bill.file.clean;

import org.td.bill.dto.ChannelBillDTO;
import org.td.bill.entity.DirtyRecord;

import java.util.ArrayList;
import java.util.List;

public class BillCleaner {
    public static class CleanResult {
        List<ChannelBillDTO> clean; List<DirtyRecord> dirty;
    }


    public CleanResult clean(List<ChannelBillDTO> raw) {
        CleanResult r = new CleanResult();
        r.clean = new ArrayList<>(); r.dirty = new ArrayList<>();
        for (ChannelBillDTO dto : raw) {
            String reason = validate(dto);
            if (reason != null) {
                r.dirty.add(new DirtyRecord(dto.getRawLine(), reason));
            } else {
                // 标准化状态映射
                dto.setStatus(mapStatus(dto));
                r.clean.add(dto);
            }
        }
        return r;
    }


    private String validate(ChannelBillDTO d) {
        if (d.getOrderId() == null || d.getOrderId().isEmpty()) return "orderId empty";
        if (d.getAmount() == null) return "amount empty";
        if (d.getAmount().signum() < 0) return "amount negative";
        return null;
    }
}