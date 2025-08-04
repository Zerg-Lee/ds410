from mrjob.job import MRJob 
class retailwords(MRJob):
    def mapper(self,key,line):
        types = line.split("\t")
        types_list =[]
        for chunk in types:
            types_list.append(chunk)
        if types_list[0]!="InvoiceNo":
            times = types_list[4].split("/")
            times_list =[]
            for chunk in times:
                times_list.append(chunk)
            yield([types_list[7],times_list[0]],[float(types_list[5])*int(types_list[3]),float(types_list[5])])
    
    def combiner(self,key,values):
        maxnum=0
        sumnum=0
        for v in values:
            sumnum = sumnum + v[0]
            if v[1] > maxnum:
                maxnum = v[1]

        yield (key,[sumnum,maxnum])

    def reducer(self,key,values):
        maxnum=0
        sumnum=0
        for v in values:
            sumnum = sumnum + v[0]
            if v[1] > maxnum:
                maxnum = v[1]

        yield (key,[sumnum,maxnum])

if __name__ == '__main__':
    retailwords.run() 
