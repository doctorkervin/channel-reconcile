package org.td.bill.file.parse;

import org.td.bill.dto.ChannelBillDTO;

import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.io.Reader;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

public class CsvBillParser implements BillParser {
    @Override
    public List<ChannelBillDTO> parse(File file) throws IOException {
        List<ChannelBillDTO> res = new ArrayList<>();
        try (Reader in = new FileReader(file)) {
            Iterable<CSVRecord> records = CSVFormat.DEFAULT
                    .withFirstRecordAsHeader()
                    .parse(in);
            for (CSVRecord r : records) {
                ChannelBillDTO dto = new ChannelBillDTO();
                dto.setOrderId(r.get("order_id"));
                dto.setChannelOrderId(r.get("channel_order_id"));
                dto.setAmount(new BigDecimal(r.get("amount")));
                dto.setPayTime(LocalDateTime.parse(r.get("pay_time")));
                dto.setBillDate(LocalDate.parse(r.get("bill_date")));
                dto.setRawLine(r.toString());
                res.add(dto);
            }
        }
        return res;
    }
}
