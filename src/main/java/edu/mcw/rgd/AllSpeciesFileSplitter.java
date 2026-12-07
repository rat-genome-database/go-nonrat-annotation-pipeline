package edu.mcw.rgd;

import edu.mcw.rgd.datamodel.SpeciesType;
import edu.mcw.rgd.process.FileDownloader2;
import edu.mcw.rgd.process.Utils;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.text.SimpleDateFormat;
import java.util.*;

/**
 *
 */
public class AllSpeciesFileSplitter {

    String dir = "data/allSpecies";
    String fname = "goa_uniprot_all.gaf.gz";
    String fnameRgd = "goa_uniprot_rgd.gaf.gz";

    public String downloadIfNew(String srcFile) throws Exception {

        // archival files ending with 'goa_uniprot_all.gaf.gz' sorted alphabetically
        List<String> arFiles = getListOfArchivalFiles();

        FileDownloader2 fd = new FileDownloader2();
        fd.setExternalFile(srcFile);
        fd.setLocalFile(dir+"/"+fname);
        fd.setPrependDateStamp(true);
        String localFile = fd.downloadNew();
        String localFileFullPath = new File(localFile).getAbsolutePath();

        if( !arFiles.contains(localFileFullPath) ) {
            arFiles.add(localFileFullPath);
        }

        // if the latest file has the same size as previously downloaded file, delete the previous file
        // -- but never delete the physical file the latest file resolves to
        //    (f.e. when the latest file is a symlink to a previous download)
        if( arFiles.size()>1 ) {
            int lastFileIndex = arFiles.size()-1;
            Path lastFile = Paths.get(arFiles.get(lastFileIndex));
            long lastFileLen = lastFile.toFile().length();

            for( int i=lastFileIndex-1; i>=0; i-- ) {
                Path f = Paths.get(arFiles.get(i));
                if( f.toFile().length()==lastFileLen && !Files.isSameFile(f, lastFile) ) {
                    Files.delete(f);
                }
            }
        }

        return arFiles.get(arFiles.size()-1);
    }

    List<String> getListOfArchivalFiles() {

        File fdir = new File(dir);
        if( !fdir.exists() ) {
            fdir.mkdirs();
        }

        List<String> fileList = new ArrayList<>();

        File[] files = fdir.listFiles();
        for( File f: files ) {
            if( f.isFile() && f.getName().endsWith(fname) ) {
                fileList.add(f.getAbsolutePath());
            }
        }

        Collections.sort(fileList);

        return fileList;
    }

    Map<Integer, String> extractFilesForRgdSpecies( String fileName ) throws Exception {

        DAO dao = new DAO();

        // map of species type to file name
        Map<Integer, String> resultMap = new HashMap<>();

        // map taxon id (surrounded by TABs) to BufferedReader
        Map<String, BufferedWriter> fileMap = new HashMap<>();

        int notNullCount = 0;
        SimpleDateFormat sdf = new SimpleDateFormat("yyyyMMdd");
        String dateAsString = sdf.format(new java.util.Date())+"_";

        for( int speciesTypeKey: SpeciesType.getSpeciesTypeKeys() ) {
            if( speciesTypeKey==SpeciesType.RAT || speciesTypeKey==SpeciesType.MOUSE ) {
                continue;
            }
            if( SpeciesType.isSearchable(speciesTypeKey) ) {
                int taxonId = SpeciesType.getTaxonomicId(speciesTypeKey);
                String species = dao.getSpeciesShortName(speciesTypeKey);

                String fname = dir + "/" + dateAsString + species + ".gaf.gz";
                resultMap.put(speciesTypeKey, fname);

                File file = new File(fname);
                if( file.exists() && file.length()>1000000 ) {
                    fileMap.put(taxonId+"", null);
                } else {
                    BufferedWriter out = Utils.openWriter(fname);
                    fileMap.put(taxonId + "", out);
                    notNullCount++;
                }
            }
        }

        if( notNullCount>0 ) {
            BufferedReader in = Utils.openReader(fileName);
            String line;
            while ((line = in.readLine()) != null) {
                // extract taxon
                int taxonPos = line.indexOf("\ttaxon:");
                if (taxonPos < 0) {
                    continue;
                }
                taxonPos += 7;

                int tabPos = line.indexOf("\t", taxonPos);
                if (tabPos < 0) {
                    continue;
                }
                String taxon = line.substring(taxonPos, tabPos);

                BufferedWriter out = fileMap.get(taxon);
                if (out != null) {
                    out.write(line);
                    out.write("\n");
                }
            }
            in.close();
        }

        for( BufferedWriter w: fileMap.values() ) {
            if( w!=null )
                w.close();
        }
        return resultMap;
    }

    /// read GAF file for all species in universe
    /// copy to output file only the lines with species that are supported in RGD
    public String filterRgdSpecies( String fileName ) throws Exception {

        SimpleDateFormat sdf = new SimpleDateFormat("yyyyMMdd");
        String dateAsString = sdf.format(new java.util.Date())+"_";
        String outFileName = dir + "/" + dateAsString + fnameRgd;

        // see if the output file is already there
        File file = new File(outFileName);
        if( !file.exists() || file.length()<1000000 ) {
            GoaFileSplitter.run(fileName, outFileName);
        }

        return outFileName;
    }
}
