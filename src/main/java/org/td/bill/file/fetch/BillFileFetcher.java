package org.td.bill.file.fetch;

import java.io.File;
import java.io.IOException;
import java.time.LocalDate;
import java.util.List;

public interface BillFileFetcher {
    List<File> fetch(LocalDate billDate) throws IOException;
}
