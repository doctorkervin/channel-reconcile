package org.td.bill.file.parse;

import org.td.bill.dto.ChannelBillDTO;

import java.io.File;
import java.io.IOException;
import java.util.List;

public interface BillParser {
    List<ChannelBillDTO> parse(File file) throws IOException;
}
